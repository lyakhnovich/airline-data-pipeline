
DROP TABLE IF EXISTS dm.route_performance_monthly;

CREATE TABLE dm.route_performance_monthly AS
WITH fct_ticket_segments_cte AS (
	SELECT fts.flight_id,
		COUNT(fts.passenger_sk) AS total_passengers,
		SUM(fts.is_boarded) AS boarded_passengers,
		SUM(fts.price) AS total_revenue
	FROM dds.fct_ticket_segments fts
	GROUP BY fts.flight_id
)
SELECT DATE_TRUNC('month', ff.scheduled_departure_date_id)::DATE AS report_month,
	dr.route_no,
	dr.departure_airport,
	dr.arrival_airport,
	COUNT(ff.flight_id) AS total_flights,
	COALESCE(SUM(ff.is_cancelled), 0) AS cancelled_flights,
	COALESCE(SUM(ff.is_delayed), 0) AS delayed_flights,
	ROUND(AVG(ff.departure_delay_min), 0) AS avg_departure_delay_min,
	COALESCE(SUM(fts_cte.total_passengers), 0) AS total_passengers,
	COALESCE(SUM(fts_cte.boarded_passengers), 0) AS boarded_passengers,
	COALESCE(SUM(fts_cte.total_revenue), 0) AS total_revenue
FROM dds.fct_flights ff
JOIN dds.dim_routes dr ON ff.route_sk = dr.route_sk
LEFT JOIN fct_ticket_segments_cte fts_cte ON ff.flight_id = fts_cte.flight_id
GROUP BY dr.route_no,
	dr.departure_airport,
	dr.arrival_airport,
	DATE_TRUNC('month', ff.scheduled_departure_date_id)::DATE
ORDER BY DATE_TRUNC('month', ff.scheduled_departure_date_id)::DATE
