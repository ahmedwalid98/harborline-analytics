# DATA-4 — Dataset Build and Validation

## 1. Dataset build
- Dataset size: Medium
- Build status: Completed
- Build duration: 1 hour

### Row counts per system

| Source system | Row count per system |
|---|---:|
| WMS | 104,311 |
| AX2012 | 112 |
| IoT | 27,239 |
| Salesforce | 37,487 |
| Carrier systems | 7,890 |

Note: The figures above were obtained from the simulator's Control Center. The order counts in Section 4 were obtained separately through database queries. The difference between these metrics has not yet been reconciled.

## 2. Database connectivity
- Database: wms
- Client: DBeaver
- User: etl_reader
- Connection: Successful

## 3. First warehouse query
- SQL executed:
 ```sql
SELECT
  w.warehouse_code,
  w.time_zone, count(*) AS orders,
  max(o.received_ts) AS latest_local
FROM wms.order_header o
JOIN wms.warehouse w USING (warehouse_id)
GROUP BY 1, 2
ORDER BY 1;
```
- Number of warehouses returned: 8
- Warehouse time zones verified: Yes

## 4. Batch generation test
- Order count before: 934,688
- Order count after: 988,253
- Number of orders added: 53,565

## Acceptance criteria
- [x] Dataset built and statistics recorded.
- [x] Connected to WMS as etl_reader.
- [x] Warehouse query successfully executed.
- [x] Order changes verified after batch generation.
