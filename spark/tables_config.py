TABLES_CONFIG = {
    # 1. Справочники (полная перезапись)
    "airports_data": {
        "mode": "full",
        "query": """
            SELECT airport_code, airport_name::text, city::text, 
                   country::text, coordinates::text, timezone 
            FROM bookings.airports_data
        """
    },
    "airplanes_data": {
        "mode": "full",
        "query": "SELECT airplane_code, model::text, range, speed FROM bookings.airplanes_data"
    },
    "seats": {
        "mode": "full",
        "query": "SELECT * FROM bookings.seats"
    },
    "routes": {
        "mode": "full",
        "query": """
            SELECT route_no, validity::text, departure_airport, arrival_airport, 
                   airplane_code, days_of_week, scheduled_time::text, duration::text 
            FROM bookings.routes
        """
    },

    # 2. Факты и транзакции (инкремент по дате)
    "flights": {
        "mode": "incremental",
        "query": "SELECT * FROM bookings.flights WHERE scheduled_departure::date = '{load_date}'"
    },
    "bookings": {
        "mode": "incremental",
        "query": "SELECT * FROM bookings.bookings WHERE book_date::date = '{load_date}'",
        "predicates": [
                "book_ref < '900000'",
                "book_ref >= '900000' AND book_ref < 'I00000'",
                "book_ref >= 'I00000' AND book_ref < 'R00000'",
                "book_ref >= 'R00000'"
            ]
    },
    "tickets": {
        "mode": "incremental",
        "query": """
            SELECT t.* FROM bookings.tickets t
            JOIN bookings.bookings b ON b.book_ref = t.book_ref
            WHERE b.book_date::date = '{load_date}'
        """
    },
    "segments": {
        "mode": "incremental",
        "query": """
            SELECT s.* FROM bookings.segments s
            JOIN bookings.tickets t ON t.ticket_no = s.ticket_no
            JOIN bookings.bookings b ON b.book_ref = t.book_ref
            WHERE b.book_date::date = '{load_date}'
        """
    },
    "boarding_passes": {
        "mode": "incremental",
        "query": """
            SELECT bp.* FROM bookings.boarding_passes bp
            JOIN bookings.flights f ON f.flight_id = bp.flight_id
            WHERE f.scheduled_departure::date = '{load_date}'
        """
    }
}