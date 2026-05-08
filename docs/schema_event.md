# Schéma d'événement raw_events

Exemple :

```json
{
  "event_id": "uuid",
  "timestamp": "2026-05-03T12:00:00.000+00:00",
  "event_time_ms": 1777809600000,
  "ingestion_time": "2026-05-03T12:00:01.000+00:00",
  "source": "opensky_network",
  "icao24": "4b1805",
  "callsign": "SWR123",
  "origin_country": "Switzerland",
  "longitude": 2.35,
  "latitude": 48.85,
  "baro_altitude": 11000.0,
  "on_ground": false,
  "velocity": 230.5,
  "true_track": 180.0,
  "vertical_rate": 0.0,
  "geo_altitude": 11100.0,
  "position_source": 0,
  "payload": {
    "icao24": "4b1805",
    "callsign": "SWR123"
  }
}
```

Le champ `event_time_ms` est utilisé par Flink pour construire `event_time` et appliquer la watermark.
