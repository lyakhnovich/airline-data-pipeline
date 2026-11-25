-- 1. Справочник пассажиров (читаем из stg)
INSERT INTO dds.dim_passengers (passenger_id, country_code, passenger_name)
SELECT DISTINCT
    passenger_id,
    SPLIT_PART(passenger_id, ' ', 1) AS country_code,
    passenger_name
FROM stg.tickets
ON CONFLICT (passenger_id) DO NOTHING;

-- 2. Справочник маршрутов SCD Type 2 (читаем из stg и возвращаем типы из TEXT)
INSERT INTO dds.dim_routes (
    route_no,
    departure_airport,
    arrival_airport,
    airplane_code,
    days_of_week,
    scheduled_time,
    duration,
    validity,
    valid_from,
    valid_to,
    is_current
)
SELECT 
    r.route_no,
    r.departure_airport,
    r.arrival_airport,
    r.airplane_code,
    r.days_of_week,
    r.scheduled_time::time,
    r.duration::interval,
    r.validity::tstzrange,
    lower(r.validity::tstzrange) AS valid_from,
    upper(r.validity::tstzrange) AS valid_to,
    r.validity::tstzrange @> bookings.now() AS is_current
FROM stg.routes r
ON CONFLICT (route_no, validity) DO UPDATE SET
    departure_airport = EXCLUDED.departure_airport,
    arrival_airport   = EXCLUDED.arrival_airport,
    airplane_code     = EXCLUDED.airplane_code,
    days_of_week      = EXCLUDED.days_of_week,
    scheduled_time    = EXCLUDED.scheduled_time,
    duration          = EXCLUDED.duration,
    is_current        = EXCLUDED.is_current,
    loaded_at         = now();

-- 3. Факты рейсов (читаем из stg)
INSERT INTO dds.fct_flights (
    flight_id,
    route_sk,
    scheduled_departure_date_id,
    actual_departure_date_id,
    status,
    scheduled_duration_min,
    actual_duration_min,
    departure_delay_min,
    arrival_delay_min,
    is_delayed,
    is_cancelled
)
SELECT 
    f.flight_id,
    dr.route_sk,
    (f.scheduled_departure AT TIME ZONE 'Europe/Moscow')::DATE AS scheduled_departure_date_id,
    (f.actual_departure AT TIME ZONE 'Europe/Moscow')::DATE AS actual_departure_date_id,
    f.status,
    ROUND(EXTRACT(EPOCH FROM (f.scheduled_arrival - f.scheduled_departure)) / 60)::INT AS scheduled_duration_min,
    ROUND(EXTRACT(EPOCH FROM (f.actual_arrival - f.actual_departure)) / 60)::INT AS actual_duration_min,
    ROUND(EXTRACT(EPOCH FROM (f.actual_departure - f.scheduled_departure)) / 60)::INT AS departure_delay_min,
    ROUND(EXTRACT(EPOCH FROM (f.actual_arrival - f.scheduled_arrival)) / 60)::INT AS arrival_delay_min,
    CASE 
        WHEN f.status = 'Delayed' 
             OR EXTRACT(EPOCH FROM (f.actual_departure - f.scheduled_departure)) / 60 > 15 
        THEN 1 
        ELSE 0 
    END AS is_delayed,
    CASE WHEN f.status = 'Cancelled' THEN 1 ELSE 0 END AS is_cancelled
FROM stg.flights f
JOIN dds.dim_routes dr 
    ON dr.route_no = f.route_no 
   AND dr.validity @> f.scheduled_departure::timestamptz
ON CONFLICT (flight_id) DO UPDATE SET
    status                   = EXCLUDED.status,
    actual_departure_date_id = EXCLUDED.actual_departure_date_id,
    actual_duration_min      = EXCLUDED.actual_duration_min,
    departure_delay_min      = EXCLUDED.departure_delay_min,
    arrival_delay_min        = EXCLUDED.arrival_delay_min,
    is_delayed               = EXCLUDED.is_delayed,
    is_cancelled             = EXCLUDED.is_cancelled,
    loaded_at                = now();

-- 4. Факты перелетов пассажиров (читаем из stg)
INSERT INTO dds.fct_ticket_segments (
    ticket_no,
    flight_id,
    passenger_sk,
    book_date_id,
    book_ref,
    fare_conditions,
    seat_no,
    price,
    is_outbound,
    is_checked_in,
    is_boarded
)
SELECT
    s.ticket_no,
    s.flight_id,
    dp.passenger_sk,
    (b.book_date AT TIME ZONE 'Europe/Moscow')::DATE AS book_date_id,
    b.book_ref,
    s.fare_conditions,
    bp.seat_no,
    s.price,
    CASE WHEN t.outbound THEN 1 ELSE 0 END AS is_outbound,
    CASE WHEN bp.ticket_no IS NOT NULL THEN 1 ELSE 0 END AS is_checked_in,
    CASE WHEN bp.boarding_time IS NOT NULL THEN 1 ELSE 0 END AS is_boarded
FROM stg.segments s
JOIN stg.tickets t
    ON t.ticket_no = s.ticket_no
JOIN stg.bookings b
    ON b.book_ref = t.book_ref
JOIN dds.dim_passengers dp
    ON dp.passenger_id = t.passenger_id
LEFT JOIN stg.boarding_passes bp
    ON bp.ticket_no = s.ticket_no AND bp.flight_id = s.flight_id
ON CONFLICT (ticket_no, flight_id) DO NOTHING;
