<?php

declare(strict_types=1);

/**
 * Skilled trades catalog for Project FastTrack searchable dropdown.
 */
final class TasksCatalog
{
    /**
     * @return array<int, array{category: string, items: array<int, string>}>
     */
    public static function all(): array
    {
        return [
            [
                'category' => 'Repairs & DIY',
                'items' => [
                    'Home repair',
                    'Appliance repair',
                    'Gardening and farming',
                    'Grafting and plant propagation',
                    'Furniture and multi-part assembly',
                    'Woodworking',
                    'Plumbing',
                    'Electrical work',
                    'Bicycle maintenance',
                    'Soldering electronics',
                ],
            ],
            [
                'category' => 'Textile & Craft Arts',
                'items' => [
                    'Sewing',
                    'Knitting',
                    'Crocheting',
                    'Loom weaving',
                    'Leathercrafting',
                    'Bookbinding',
                    'Jewelry making',
                    'Pottery and ceramics',
                ],
            ],
            [
                'category' => 'Professional Trades & Industrial',
                'items' => [
                    'Automotive repair and maintenance',
                    'Warehousing and logistics',
                    'Construction and woodworking',
                    'Laboratory work',
                    'Heavy machinery controls',
                    'Assembly line packaging',
                    'Watch repair',
                    'Leathercrafting',
                    'Model building',
                    'Small-engine servicing and carburetor cleaning',
                    'Bicycle tuning',
                    'Woodworking joinery',
                    'Tire repair and mounting',
                    'Locksmithing and key cutting',
                    '3D printer troubleshooting',
                ],
            ],
            [
                'category' => 'Hobbies & Arts',
                'items' => [
                    'Drawing',
                    'Painting',
                    'Ceramics',
                    'Playing instruments',
                    'Model building',
                    'Outdoor survival and camping',
                    'Calligraphy',
                ],
            ],
            [
                'category' => 'Technology & Computing',
                'items' => [
                    'Using computers or devices such as audio mixers',
                    'Product demos',
                    'VR and AR interaction',
                    '3D printer setup and maintenance',
                    'Smartphone screen replacement',
                    'Laptop teardowns',
                    'Soldering and microsoldering',
                    'Camera, lighting, and audio rig setup',
                    'Printer and copier servicing',
                    'Network cabling',
                    'Gaming console refurbishment',
                ],
            ],
            [
                'category' => 'Specialized & Professional',
                'items' => [
                    'Professional barista work',
                    'Professional floristry',
                    'Sushi preparation',
                    'Tea bar work',
                    'Chef and knife work',
                    'Lab protocols such as pipetting and titration',
                ],
            ],
        ];
    }

    public static function isValidTask(string $taskName): bool
    {
        foreach (self::all() as $group) {
            if (in_array($taskName, $group['items'], true)) {
                return true;
            }
        }

        return false;
    }

    public static function findCategory(string $taskName): ?string
    {
        foreach (self::all() as $group) {
            if (in_array($taskName, $group['items'], true)) {
                return $group['category'];
            }
        }

        return null;
    }
}
