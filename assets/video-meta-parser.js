/**
 * Lightweight zero-dependency MP4/MOV (ISOBMFF) header metadata parser for browsers.
 * Reads only container boxes via File.slice() (supports >4GB files via 64-bit largesize)
 * without loading the full video into memory or modifying/compressing any bytes.
 *
 * Extracts:
 * - width, height, durationSeconds (via <video> + box fallback)
 * - fps (calculated from video track mdhd timescale + stts sample counts/deltas)
 * - hasAudio (checks presence of 'soun' track handler)
 * - isHdr, hdrFormat (detects Dolby Vision dvh1/dvhe/dvcC/dvvC & colr nclx PQ/HLG)
 * - videoCodec (e.g. H.264, HEVC, AV1, VP9)
 * - recordedAtIso, sessionStartLocal, utcOffset, recordedAtSource (QuickTime creationdate / mvhd / lastModified)
 */
(function (global) {
  'use strict';

  const MAC_EPOCH_OFFSET_SEC = 2082844800; // Seconds between 1904-01-01 and 1970-01-01
  const MAX_MOOV_BYTES = 16 * 1024 * 1024; // 16 MB safety cap for moov atom
  const CODEC_LABELS = {
    avc1: 'H.264 (avc1)',
    avc3: 'H.264 (avc3)',
    hvc1: 'HEVC / H.265 (hvc1)',
    hev1: 'HEVC / H.265 (hev1)',
    dvh1: 'Dolby Vision HEVC (dvh1)',
    dvhe: 'Dolby Vision HEVC (dvhe)',
    dva1: 'Dolby Vision AVC (dva1)',
    dvav: 'Dolby Vision AVC (dvav)',
    av01: 'AV1 (av01)',
    vp09: 'VP9 (vp09)',
    mp4v: 'MPEG-4 (mp4v)',
    apch: 'Apple ProRes',
    apcn: 'Apple ProRes',
    apcs: 'Apple ProRes',
    apco: 'Apple ProRes',
    ap4h: 'Apple ProRes 4444',
  };

  function pad2(n) {
    return String(n).padStart(2, '0');
  }

  function formatLocalTimestamp(date) {
    const d = date instanceof Date && !Number.isNaN(date.getTime()) ? date : new Date();
    const local = `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}T${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    const tzMin = -d.getTimezoneOffset();
    const tzSign = tzMin >= 0 ? '+' : '-';
    const offset = `${tzSign}${pad2(Math.floor(Math.abs(tzMin) / 60))}:${pad2(Math.abs(tzMin) % 60)}`;
    return { sessionStartLocal: local, utcOffset: offset, iso: d.toISOString() };
  }

  function parseIsoWithOffset(rawStr) {
    const str = String(rawStr || '').trim();
    // Matches e.g. 2026-12-29T14:32:10+0700 or 2026-12-29T14:32:10+07:00 or Z
    const m = str.match(/^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?(Z|[+\-]\d{2}:?\d{2})?$/i);
    if (!m) return null;
    const localPart = m[1];
    let tz = m[2] || '';
    if (tz.toUpperCase() === 'Z') {
      const d = new Date(str);
      if (Number.isNaN(d.getTime())) return null;
      return formatLocalTimestamp(d);
    }
    if (/^[+\-]\d{4}$/.test(tz)) {
      tz = tz.slice(0, 3) + ':' + tz.slice(3);
    }
    const parsed = new Date(tz ? `${localPart}${tz}` : localPart);
    if (Number.isNaN(parsed.getTime())) return null;
    return {
      sessionStartLocal: localPart,
      utcOffset: tz || formatLocalTimestamp(parsed).utcOffset,
      iso: parsed.toISOString(),
    };
  }

  function readFourCC(view, offset) {
    if (offset + 4 > view.byteLength) return '';
    return String.fromCharCode(
      view.getUint8(offset),
      view.getUint8(offset + 1),
      view.getUint8(offset + 2),
      view.getUint8(offset + 3)
    );
  }

  function readUint64(view, offset) {
    if (offset + 8 > view.byteLength) return 0;
    const hi = view.getUint32(offset, false);
    const lo = view.getUint32(offset + 4, false);
    return hi * 4294967296 + lo;
  }

  function readUtf8(view, start, end) {
    const safeEnd = Math.min(end, view.byteLength);
    if (safeEnd <= start) return '';
    const bytes = new Uint8Array(view.buffer, view.byteOffset + start, safeEnd - start);
    try {
      return new TextDecoder('utf-8', { fatal: false }).decode(bytes);
    } catch (_) {
      let s = '';
      for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
      return s;
    }
  }

  async function readSlice(file, start, length) {
    const end = Math.min(file.size, start + length);
    if (start >= file.size || end <= start) {
      return new ArrayBuffer(0);
    }
    const blob = file.slice(start, end);
    if (typeof blob.arrayBuffer === 'function') {
      return blob.arrayBuffer();
    }
    return new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onload = () => resolve(reader.result);
      reader.onerror = () => reject(reader.error || new Error('FileReader error'));
      reader.readAsArrayBuffer(blob);
    });
  }

  /**
   * Walk top-level ISOBMFF boxes in a File without reading mdat payloads.
   */
  async function findTopLevelBoxes(file) {
    let offset = 0;
    let ftypBrand = '';
    let moovBox = null;
    let guard = 0;

    while (offset + 8 <= file.size && guard < 128) {
      guard++;
      const hdrBuf = await readSlice(file, offset, 16);
      if (hdrBuf.byteLength < 8) break;
      const view = new DataView(hdrBuf);
      let size = view.getUint32(0, false);
      const type = readFourCC(view, 4);
      let headerSize = 8;

      if (size === 1) {
        if (hdrBuf.byteLength < 16) break;
        size = readUint64(view, 8);
        headerSize = 16;
      } else if (size === 0) {
        size = file.size - offset;
      }

      if (size < headerSize || offset + size > file.size + 16) {
        break;
      }

      if (type === 'ftyp' && !ftypBrand) {
        const ftypBuf = await readSlice(file, offset + headerSize, Math.min(size - headerSize, 32));
        if (ftypBuf.byteLength >= 4) {
          ftypBrand = readFourCC(new DataView(ftypBuf), 0).trim();
        }
      } else if (type === 'moov') {
        moovBox = { offset, size, headerSize };
        break;
      }

      offset += size;
    }

    return { ftypBrand, moovBox };
  }

  function iterChildBoxes(view, start, end, callback) {
    let pos = start;
    while (pos + 8 <= end) {
      let size = view.getUint32(pos, false);
      const type = readFourCC(view, pos + 4);
      let headerSize = 8;
      if (size === 1 && pos + 16 <= end) {
        size = readUint64(view, pos + 8);
        headerSize = 16;
      } else if (size === 0) {
        size = end - pos;
      }
      if (size < headerSize || pos + size > end) {
        break;
      }
      callback(type, pos + headerSize, pos + size);
      pos += size;
    }
  }

  function parseMvhd(view, start, end) {
    if (start + 20 > end) return null;
    const version = view.getUint8(start);
    let creationTime = 0;
    let timescale = 0;
    let duration = 0;

    if (version === 1 && start + 32 <= end) {
      creationTime = readUint64(view, start + 4);
      timescale = view.getUint32(start + 20, false);
      duration = readUint64(view, start + 24);
    } else if (version === 0 && start + 20 <= end) {
      creationTime = view.getUint32(start + 4, false);
      timescale = view.getUint32(start + 12, false);
      duration = view.getUint32(start + 16, false);
    }

    let creationDate = null;
    if (creationTime > MAC_EPOCH_OFFSET_SEC + 946684800) {
      // Valid unix timestamp after year 2000
      const unixSec = creationTime - MAC_EPOCH_OFFSET_SEC;
      const d = new Date(unixSec * 1000);
      if (!Number.isNaN(d.getTime()) && d.getUTCFullYear() >= 2000 && d.getUTCFullYear() <= 2100) {
        creationDate = d;
      }
    }

    const durationSec = timescale > 0 && duration > 0 ? duration / timescale : 0;
    return { creationDate, durationSec };
  }

  function parseQuickTimeMeta(view, start, end, out) {
    // meta can be a FullBox (4 bytes version/flags) or plain box (QuickTime)
    let childStart = start;
    if (start + 12 <= end) {
      const maybeFirstType = readFourCC(view, start + 4);
      if (maybeFirstType !== 'hdlr' && maybeFirstType !== 'keys' && maybeFirstType !== 'ilst') {
        childStart = start + 4;
      }
    }

    const keys = [];
    let ilstRange = null;

    iterChildBoxes(view, childStart, end, (type, cStart, cEnd) => {
      if (type === 'keys' && cStart + 8 <= cEnd) {
        const entryCount = view.getUint32(cStart + 4, false);
        let pos = cStart + 8;
        for (let i = 0; i < entryCount && pos + 8 <= cEnd; i++) {
          const kSize = view.getUint32(pos, false);
          if (kSize < 8 || pos + kSize > cEnd) break;
          const keyName = readUtf8(view, pos + 8, pos + kSize).trim();
          keys.push(keyName);
          pos += kSize;
        }
      } else if (type === 'ilst') {
        ilstRange = { start: cStart, end: cEnd };
      }
    });

    if (ilstRange && keys.length > 0) {
      iterChildBoxes(view, ilstRange.start, ilstRange.end, (type, itemStart, itemEnd) => {
        // Box type is 1-based index into keys
        const idx =
          (type.charCodeAt(0) << 24) |
          (type.charCodeAt(1) << 16) |
          (type.charCodeAt(2) << 8) |
          type.charCodeAt(3);
        const keyName = keys[idx - 1];
        if (!keyName) return;

        iterChildBoxes(view, itemStart, itemEnd, (subType, dStart, dEnd) => {
          if (subType === 'data' && dStart + 8 < dEnd) {
            const textVal = readUtf8(view, dStart + 8, dEnd).trim();
            if (!textVal) return;
            if (keyName === 'com.apple.quicktime.creationdate') {
              out.qtCreationDate = textVal;
            } else if (keyName === 'com.apple.quicktime.make') {
              out.cameraMake = textVal;
            } else if (keyName === 'com.apple.quicktime.model') {
              out.cameraModel = textVal;
            }
          }
        });
      });
    }
  }

  function parseStsdVideoEntry(view, start, end, result) {
    // FullBox: 4 bytes version/flags + 4 bytes entry_count
    if (start + 8 > end) return;
    const entryCount = view.getUint32(start + 4, false);
    let pos = start + 8;

    for (let i = 0; i < entryCount && pos + 8 <= end; i++) {
      const entrySize = view.getUint32(pos, false);
      const codecFourCC = readFourCC(view, pos + 4);
      if (entrySize < 8 || pos + entrySize > end) break;

      if (!result.videoCodecFourCC) {
        result.videoCodecFourCC = codecFourCC;
        result.videoCodec = CODEC_LABELS[codecFourCC] || codecFourCC;
      }

      if (codecFourCC === 'dvh1' || codecFourCC === 'dvhe' || codecFourCC === 'dva1' || codecFourCC === 'dvav') {
        result.isHdr = true;
        result.hdrFormat = 'Dolby Vision';
      }

      // VisualSampleEntry fixed header is 78 bytes after the 8-byte box header (total 86 bytes)
      const childStart = pos + 86;
      const entryEnd = pos + entrySize;
      if (childStart < entryEnd) {
        iterChildBoxes(view, childStart, entryEnd, (subType, sStart, sEnd) => {
          if (subType === 'dvcC' || subType === 'dvvC') {
            result.isHdr = true;
            result.hdrFormat = 'Dolby Vision';
          } else if (subType === 'colr' && sStart + 10 <= sEnd) {
            const colorType = readFourCC(view, sStart);
            if (colorType === 'nclx' || colorType === 'nclc') {
              const transferCharacteristics = view.getUint16(sStart + 6, false);
              if (transferCharacteristics === 16) {
                result.isHdr = true;
                if (!result.hdrFormat) result.hdrFormat = 'HDR10 (PQ)';
              } else if (transferCharacteristics === 18) {
                result.isHdr = true;
                if (!result.hdrFormat) result.hdrFormat = 'HDR (HLG)';
              }
            }
          } else if (subType === 'mdcv' || subType === 'clli') {
            result.isHdr = true;
            if (!result.hdrFormat) result.hdrFormat = 'HDR10';
          }
        });
      }

      pos += entrySize;
    }
  }

  function parseTrack(view, start, end, result) {
    let handlerType = '';
    let mdhdTimescale = 0;
    let mdhdDuration = 0;
    let sttsSampleCount = 0;
    let sttsTotalDelta = 0;
    let stsdRange = null;

    iterChildBoxes(view, start, end, (type, cStart, cEnd) => {
      if (type !== 'mdia') return;

      iterChildBoxes(view, cStart, cEnd, (mType, mStart, mEnd) => {
        if (mType === 'hdlr' && mStart + 12 <= mEnd) {
          handlerType = readFourCC(view, mStart + 8);
        } else if (mType === 'mdhd' && mStart + 20 <= mEnd) {
          const ver = view.getUint8(mStart);
          if (ver === 1 && mStart + 32 <= mEnd) {
            mdhdTimescale = view.getUint32(mStart + 20, false);
            mdhdDuration = readUint64(view, mStart + 24);
          } else if (ver === 0 && mStart + 20 <= mEnd) {
            mdhdTimescale = view.getUint32(mStart + 12, false);
            mdhdDuration = view.getUint32(mStart + 16, false);
          }
        } else if (mType === 'minf') {
          iterChildBoxes(view, mStart, mEnd, (minfType, minfStart, minfEnd) => {
            if (minfType !== 'stbl') return;
            iterChildBoxes(view, minfStart, minfEnd, (sType, sStart, sEnd) => {
              if (sType === 'stts' && sStart + 8 <= sEnd) {
                const count = view.getUint32(sStart + 4, false);
                let p = sStart + 8;
                for (let i = 0; i < count && p + 8 <= sEnd; i++) {
                  const sc = view.getUint32(p, false);
                  const sd = view.getUint32(p + 4, false);
                  sttsSampleCount += sc;
                  sttsTotalDelta += sc * sd;
                  p += 8;
                }
              } else if (sType === 'stsd') {
                stsdRange = { start: sStart, end: sEnd };
              }
            });
          });
        }
      });
    });

    if (handlerType === 'soun') {
      result.hasAudio = true;
    } else if (handlerType === 'vide') {
      result.hasVideo = true;
      if (mdhdTimescale > 0) {
        if (sttsSampleCount > 0 && sttsTotalDelta > 0) {
          const rawFps = (sttsSampleCount * mdhdTimescale) / sttsTotalDelta;
          if (rawFps >= 1 && rawFps <= 240) {
            result.fps = Math.round(rawFps * 100) / 100;
          }
        } else if (sttsSampleCount > 0 && mdhdDuration > 0) {
          const rawFps = (sttsSampleCount * mdhdTimescale) / mdhdDuration;
          if (rawFps >= 1 && rawFps <= 240) {
            result.fps = Math.round(rawFps * 100) / 100;
          }
        }
      }
      if (stsdRange) {
        parseStsdVideoEntry(view, stsdRange.start, stsdRange.end, result);
      }
    }
  }

  async function parseIsoBmffBuffer(moovBuf, ftypBrand) {
    const view = new DataView(moovBuf);
    const result = {
      parsed: true,
      container: ftypBrand === 'qt' ? 'MOV' : (ftypBrand ? ftypBrand.toUpperCase() : 'MP4'),
      hasVideo: false,
      hasAudio: false,
      fps: 0,
      isHdr: false,
      hdrFormat: '',
      videoCodec: '',
      videoCodecFourCC: '',
      creationDate: null,
      qtCreationDate: '',
      cameraMake: '',
      cameraModel: '',
      durationSec: 0,
    };

    iterChildBoxes(view, 0, view.byteLength, (type, start, end) => {
      if (type === 'mvhd') {
        const mvhd = parseMvhd(view, start, end);
        if (mvhd) {
          result.creationDate = mvhd.creationDate;
          result.durationSec = mvhd.durationSec;
        }
      } else if (type === 'trak') {
        parseTrack(view, start, end, result);
      } else if (type === 'meta') {
        parseQuickTimeMeta(view, start, end, result);
      }
    });

    return result;
  }

  function readHtmlVideoMeta(file) {
    return new Promise((resolve) => {
      if (typeof document === 'undefined' || typeof URL === 'undefined') {
        resolve({ durationSeconds: 0, width: 0, height: 0 });
        return;
      }
      const video = document.createElement('video');
      video.preload = 'metadata';
      const objectUrl = URL.createObjectURL(file);
      const timer = setTimeout(() => {
        URL.revokeObjectURL(objectUrl);
        resolve({ durationSeconds: 0, width: 0, height: 0 });
      }, 5000);

      video.onloadedmetadata = () => {
        clearTimeout(timer);
        const dur = Number.isFinite(video.duration) ? Math.round(video.duration) : 0;
        const width = Number.isFinite(video.videoWidth) ? video.videoWidth : 0;
        const height = Number.isFinite(video.videoHeight) ? video.videoHeight : 0;
        URL.revokeObjectURL(objectUrl);
        resolve({ durationSeconds: dur, width, height });
      };
      video.onerror = () => {
        clearTimeout(timer);
        URL.revokeObjectURL(objectUrl);
        resolve({ durationSeconds: 0, width: 0, height: 0 });
      };
      video.src = objectUrl;
    });
  }

  function isFpsCompliant(fps) {
    if (!fps || fps <= 0) return true; // Unknown FPS: don't false-reject
    // Accept ~30 fps (28.5..31.5, incl. 29.97) or ~60 fps (57.0..63.0, incl. 59.94)
    return (fps >= 28.5 && fps <= 31.5) || (fps >= 57.0 && fps <= 63.0);
  }

  async function inspect(file) {
    const htmlMeta = await readHtmlVideoMeta(file);
    let containerMeta = {
      parsed: false,
      container: '',
      hasVideo: false,
      hasAudio: null, // null = unknown (non-MP4/MOV or moov unreadable)
      fps: 0,
      isHdr: false,
      hdrFormat: '',
      videoCodec: '',
      creationDate: null,
      qtCreationDate: '',
      cameraMake: '',
      cameraModel: '',
      durationSec: 0,
    };

    try {
      const { ftypBrand, moovBox } = await findTopLevelBoxes(file);
      if (moovBox && moovBox.size > moovBox.headerSize && moovBox.size <= MAX_MOOV_BYTES) {
        const moovPayload = await readSlice(
          file,
          moovBox.offset + moovBox.headerSize,
          moovBox.size - moovBox.headerSize
        );
        if (moovPayload.byteLength > 0) {
          containerMeta = await parseIsoBmffBuffer(moovPayload, ftypBrand);
        }
      }
    } catch (_) {
      // Gracefully fall back to HTML5 metadata + file.lastModified
    }

    const durationSeconds = htmlMeta.durationSeconds > 0
      ? htmlMeta.durationSeconds
      : Math.round(containerMeta.durationSec || 0);

    let timeInfo = null;
    let recordedAtSource = 'file_last_modified';
    if (containerMeta.qtCreationDate) {
      timeInfo = parseIsoWithOffset(containerMeta.qtCreationDate);
      if (timeInfo) recordedAtSource = 'quicktime_meta';
    }
    if (!timeInfo && containerMeta.creationDate) {
      timeInfo = formatLocalTimestamp(containerMeta.creationDate);
      recordedAtSource = 'mp4_mvhd';
    }
    if (!timeInfo) {
      const fallbackDate = file.lastModified ? new Date(file.lastModified) : new Date();
      timeInfo = formatLocalTimestamp(fallbackDate);
      recordedAtSource = 'file_last_modified';
    }

    const minDim = (htmlMeta.width > 0 && htmlMeta.height > 0)
      ? Math.min(htmlMeta.width, htmlMeta.height)
      : 0;

    return {
      width: htmlMeta.width,
      height: htmlMeta.height,
      durationSeconds,
      fps: containerMeta.fps || 0,
      fpsOk: isFpsCompliant(containerMeta.fps || 0),
      hasAudio: containerMeta.parsed ? Boolean(containerMeta.hasAudio) : null,
      isHdr: Boolean(containerMeta.isHdr),
      hdrFormat: containerMeta.hdrFormat || '',
      videoCodec: containerMeta.videoCodec || '',
      container: containerMeta.container || '',
      cameraModelHint: [containerMeta.cameraMake, containerMeta.cameraModel].filter(Boolean).join(' '),
      lowRes: minDim > 0 && minDim < 1080,
      metadataParsed: Boolean(containerMeta.parsed),
      sessionStartLocal: timeInfo.sessionStartLocal,
      utcOffset: timeInfo.utcOffset,
      recordedAtIso: timeInfo.iso,
      recordedAtSource,
    };
  }

  const api = {
    inspect,
    parseIsoBmffBuffer,
    isFpsCompliant,
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = api;
  } else {
    global.VideoMetaParser = api;
  }
})(typeof window !== 'undefined' ? window : globalThis);
