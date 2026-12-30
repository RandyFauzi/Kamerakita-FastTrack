<?php

declare(strict_types=1);

/**
 * Active Skilled Trades catalog aligned with the client's extended brief
 * (4 categories, 34 accepted activities, zero duplicates).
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
                'category' => 'Repairs',
                'items' => [
                    'Home repair',
                    'Appliance repair',
                    'Smartphone screen replacement',
                    'Laptop teardowns',
                    'Bicycle maintenance',
                    'Bicycle tuning',
                    'Furniture and multi-part assembly',
                    'Plumbing',
                    'Electrical work',
                    'Soldering electronics',
                    'Soldering and microsoldering',
                ],
            ],
            [
                'category' => 'Workshops & Trades',
                'items' => [
                    'Automotive repair and maintenance',
                    'Tire repair and mounting',
                    'Small-engine servicing and carburetor cleaning',
                    'Woodworking',
                    'Woodworking joinery',
                    'Construction and woodworking',
                    'Watch repair',
                    'Locksmithing and key cutting',
                    'Laboratory work',
                    'Lab protocols such as pipetting and titration',
                    'Assembly line packaging',
                ],
            ],
            [
                'category' => 'Textile & Crafts',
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
                'category' => 'Skilled Jobs',
                'items' => [
                    'Professional barista work',
                    'Professional floristry',
                    'Sushi preparation',
                    'Chef and knife work',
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
