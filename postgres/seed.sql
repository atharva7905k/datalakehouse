-- Synthetic fixtures. Executed once inside the versioned bootstrap transaction.
SET LOCAL search_path = construction, pg_catalog;
SET LOCAL timezone = 'Asia/Kolkata';
INSERT INTO projects (project_name, city, created_at) VALUES
    ('Demo Terraces', 'Pune', '2024-01-01'), ('Demo Gardens', 'Pune', '2024-01-01'),
    ('Demo Harbour', 'Mumbai', '2024-01-01'), ('Demo Grove', 'Bengaluru', '2024-01-01');
INSERT INTO rate_cards (city, effective_from, inr_per_sqft) VALUES
    ('Pune', '2024-01-01', 5000), ('Pune', '2024-07-01', 5500),
    ('Mumbai', '2024-01-01', 8000), ('Mumbai', '2024-07-01', 8500),
    ('Bengaluru', '2024-01-01', 6200);
INSERT INTO floors (project_id, floor_number, area_sqft, created_at)
SELECT project_id, n, 1000 + 10 * n, '2024-01-10'
FROM projects CROSS JOIN generate_series(1, 5) AS n WHERE project_name <> 'Demo Gardens';
UPDATE floors SET status = 'under_construction', construction_started_at = '2024-02-01' WHERE floor_number <= 4;
UPDATE floors SET status = 'completed', completed_at = '2024-05-01' WHERE floor_number <= 3;
UPDATE floors SET status = 'sold', sold_at = '2024-06-30' WHERE floor_number = 1;
UPDATE floors SET status = 'sold', sold_at = '2024-07-01' WHERE floor_number = 2;
