CREATE TEMP VIEW facts AS
SELECT p.city, p.project_id, p.project_name, f.floor_id, f.status, f.sold_at, f.booked_inr,
       round(f.area_sqft * historical.inr_per_sqft, 2) AS completion_inr,
       round(f.area_sqft * current_rate.inr_per_sqft, 2) AS inventory_inr,
       epoch_us(f.completed_at) - epoch_us(f.construction_started_at) AS build_us,
       epoch_us(f.sold_at) - epoch_us(f.completed_at) AS sale_us
FROM projects p CROSS JOIN report
LEFT JOIN floors f USING (project_id)
LEFT JOIN LATERAL (
    SELECT inr_per_sqft FROM rate_cards WHERE city=p.city AND effective_from<=f.completed_at
    ORDER BY effective_from DESC LIMIT 1
) historical ON true
LEFT JOIN LATERAL (
    SELECT inr_per_sqft FROM rate_cards WHERE city=p.city AND effective_from<=report.at_time
    ORDER BY effective_from DESC LIMIT 1
) current_rate ON true;

CREATE TEMP VIEW totals AS
SELECT CASE WHEN grouping(city)=1 THEN 'overall' WHEN grouping(project_id)=1 THEN 'city' ELSE 'project' END AS grain,
       city, project_id, project_name, count(DISTINCT project_id) AS projects, count(floor_id) AS floors,
       count(*) FILTER (status='planned') AS planned,
       count(*) FILTER (status='under_construction') AS under_construction,
       count(*) FILTER (status='completed') AS completed,
       count(*) FILTER (status='sold') AS sold,
       completed+sold AS finished, floors-sold AS unsold,
       coalesce(sum(completion_inr) FILTER (status IN ('completed','sold')),0) AS completion_inr,
       finished-count(completion_inr) FILTER (status IN ('completed','sold')) AS completion_missing,
       coalesce(sum(booked_inr) FILTER (status='sold'),0) AS booked_inr,
       sold-count(booked_inr) FILTER (status='sold') AS booked_missing,
       coalesce(sum(inventory_inr) FILTER (status<>'sold'),0) AS pipeline_inr,
       unsold-count(inventory_inr) FILTER (status<>'sold') AS pipeline_missing,
       coalesce(sum(inventory_inr) FILTER (status='completed'),0) AS completed_unsold_inr,
       completed-count(inventory_inr) FILTER (status='completed') AS inventory_missing,
       coalesce(sum(build_us) FILTER (status IN ('completed','sold') AND build_us>=0),0) AS build_us,
       count(*) FILTER (status IN ('completed','sold') AND build_us>=0) AS build_count,
       coalesce(sum(sale_us) FILTER (status='sold' AND sale_us>=0),0) AS sale_us,
       count(*) FILTER (status='sold' AND sale_us>=0) AS sale_count
FROM facts
GROUP BY GROUPING SETS ((), (city), (city,project_id,project_name));

CREATE TEMP VIEW months AS
WITH bounds AS (
    SELECT date_trunc('month',timezone('Asia/Kolkata',coalesce(min(p.created_at),r.at_time))) AS first_month,
           date_trunc('month',timezone('Asia/Kolkata',r.at_time)) AS last_month
    FROM report r LEFT JOIN projects p ON true GROUP BY r.at_time
), calendar AS (
    SELECT m::DATE AS month, m<last_month AS closed FROM bounds,
    LATERAL generate_series(first_month,last_month,INTERVAL '1 month') AS series(m)
), sales AS (
    SELECT city, project_id, date_trunc('month',timezone('Asia/Kolkata',sold_at))::DATE AS month,
           sum(booked_inr) AS amount, count(*) AS sold, count(*)-count(booked_inr) AS missing
    FROM facts WHERE status='sold'
    GROUP BY GROUPING SETS ((month),(city,month),(city,project_id,month))
), filled AS (
    SELECT t.grain,t.city,t.project_id,t.project_name,c.month,c.closed,coalesce(s.amount,0) AS amount,
           coalesce(s.sold,0) AS sold,coalesce(s.missing,0) AS missing
    FROM totals t CROSS JOIN calendar c LEFT JOIN sales s
    ON t.city IS NOT DISTINCT FROM s.city AND t.project_id IS NOT DISTINCT FROM s.project_id AND c.month=s.month
)
SELECT *, lag(amount) OVER w AS previous_amount, lag(missing) OVER w AS previous_missing,
       lag(sold) OVER w AS previous_sold
FROM filled WINDOW w AS (PARTITION BY grain,city,project_id ORDER BY month);
