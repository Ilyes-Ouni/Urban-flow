# Expected Results

## Batch KPI Output

Example output columns:

```text
event_date,city,road_id,hour,traffic_volume,avg_speed,min_speed,max_speed,congested_events,congestion_ratio,severity
2026-06-24,Tunis,A1,8,240,42.7,12.3,78.5,52,0.2167,LOW
2026-06-24,Ariana,Lac-2,18,310,18.4,4.2,41.8,211,0.6806,HIGH
```

## Streaming Console Output

```text
+------------------------------------------+------+-------+--------------+---------+--------+
|window                                    |city  |road_id|traffic_volume|avg_speed|severity|
+------------------------------------------+------+-------+--------------+---------+--------+
|{2026-06-24 18:00:00, 2026-06-24 18:01:00}|Tunis |Lac-2  |78            |17.82    |HIGH    |
+------------------------------------------+------+-------+--------------+---------+--------+
```

## Alert Output

```json
{"event_id":"EVT-20260624-000612","event_time":"2026-06-24T18:04:21","city":"Tunis","road_id":"Lac-2","speed":9.4,"vehicle_type":"taxi","alert_type":"CONGESTION","severity":"HIGH"}
```
