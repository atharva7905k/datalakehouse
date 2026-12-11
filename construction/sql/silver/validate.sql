-- Return one diagnostic per broken business invariant. Empty is success.
WITH images AS (
    SELECT after_image.* FROM floors_history WHERE after_image IS NOT NULL
), levels AS (
    SELECT *, list_position(['planned','under_construction','completed','sold'], status) AS level FROM images
), sales AS (
    SELECT after_image AS f, op, source_lsn FROM floors_history WHERE after_image.status='sold'
)
SELECT 'invalid floor status, area, milestone or booking fields' AS violation FROM levels
WHERE level IS NULL OR area_sqft <= 0
   OR (construction_started_at IS NOT NULL) <> (level >= 2)
   OR (completed_at IS NOT NULL) <> (level >= 3)
   OR (sold_at IS NOT NULL) <> (level = 4)
   OR (booked_rate_id IS NOT NULL) <> (level = 4)
   OR (booked_inr IS NOT NULL) <> (level = 4)
   OR construction_started_at < created_at OR completed_at < construction_started_at OR sold_at < completed_at
UNION ALL
SELECT 'invalid floor transition or change to locked facts' FROM floors_history
WHERE (op='c' AND after_image.status <> 'planned')
   OR (op='d' AND before_image.status NOT IN ('planned','under_construction'))
   OR (op='u' AND (
      before_image.status='sold' OR before_image.project_id <> after_image.project_id
      OR before_image.floor_number <> after_image.floor_number OR before_image.created_at <> after_image.created_at
      OR (before_image.construction_started_at IS NOT NULL AND before_image.construction_started_at IS DISTINCT FROM after_image.construction_started_at)
      OR (before_image.completed_at IS NOT NULL AND (before_image.completed_at IS DISTINCT FROM after_image.completed_at
          OR before_image.area_sqft <> after_image.area_sqft))
      OR (before_image.status <> after_image.status AND (before_image.status,after_image.status)
          NOT IN (('planned','under_construction'),('under_construction','completed'),('completed','sold')))))
UNION ALL
SELECT 'unknown project' FROM floors f ANTI JOIN projects p USING(project_id)
UNION ALL
SELECT 'invalid project' FROM projects WHERE trim(project_name)='' OR city NOT IN ('Mumbai','Pune','Bengaluru')
UNION ALL
SELECT 'duplicate project' FROM projects GROUP BY city,project_name HAVING count(*) > 1
UNION ALL
SELECT 'duplicate floor number' FROM floors GROUP BY project_id,floor_number HAVING count(*) > 1
UNION ALL
SELECT 'invalid rate' FROM rate_cards WHERE inr_per_sqft <= 0 OR city NOT IN ('Mumbai','Pune','Bengaluru')
UNION ALL
SELECT 'duplicate effective rate' FROM rate_cards GROUP BY city,effective_from HAVING count(*) > 1
UNION ALL
SELECT 'rate card is not append-only' FROM rate_cards_history WHERE op NOT IN ('c','r')
UNION ALL
SELECT 'invalid booked city, rate, date or amount' FROM sales s
LEFT JOIN projects p ON p.project_id=s.f.project_id
LEFT JOIN rate_cards r ON r.rate_id=s.f.booked_rate_id
WHERE r.rate_id IS NULL OR p.city IS DISTINCT FROM r.city OR r.effective_from > s.f.sold_at
   OR s.f.booked_inr <> round(s.f.area_sqft * r.inr_per_sqft, 2)
   OR (s.op='u' AND r.rate_id IS DISTINCT FROM (
       SELECT h.entity_id FROM rate_cards_history h
       WHERE h.after_image.city=p.city AND h.after_image.effective_from <= s.f.sold_at
         AND (h.op='r' OR h.source_lsn <= s.source_lsn)
       ORDER BY h.after_image.effective_from DESC LIMIT 1))
