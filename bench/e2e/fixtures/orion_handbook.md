# Orion Freight Operations Handbook (fictional, for evaluation only)

## 1. Company overview
Orion Freight is a mid-sized logistics company headquartered in Nagpur. It runs road freight across
central India and operates four regional warehouses. The company employs roughly 1,200 people, of whom
about 300 work in the warehouses and 140 in the technology team. Orion's stated mission is to deliver
temperature-sensitive cargo on time with full traceability from pickup to delivery.

## 2. Warehouse network
The four warehouses are in Pune, Indore, Raipur and Hyderabad. The Pune warehouse is the largest, with
42 loading docks, and it ships outbound pallets every Monday and Thursday. The Raipur site handles only
bulk agricultural goods. Every forklift driver must hold a valid safety certificate, renewed every
eighteen months, and no one may operate a forklift during the night shift without a second person present.

## 3. Cold-chain standards
Pharmaceutical cargo must be kept between 2 and 8 degrees Celsius for the entire journey. Each
refrigerated truck carries two independent temperature loggers that record a reading every five minutes.
If a logger reports a temperature outside the allowed range for more than twenty minutes, the shipment is
quarantined on arrival and the quality team must inspect it within four hours before it can be released.

## 4. Refund and claims policy
Customers can request a refund for damaged or late shipments within 30 days of delivery. Refunds below
4,500 rupees can be approved by the regional operations manager. Refunds above 4,500 rupees require
written approval from the finance controller, who must respond within three business days. Claims for
lost cargo are handled separately by the insurance desk in Nagpur and are never refunded directly.

## 5. On-call and incident response
The technology team runs a primary and a secondary on-call engineer. The on-call rotation lasts nine days
and hands over every Wednesday at 10 am. If the primary does not acknowledge a page within fifteen minutes,
the pager escalates to the platform lead. Severity-one incidents require a written postmortem within five
working days, and postmortems are blameless by policy.

## 6. Fleet and maintenance
Orion operates 310 trucks, of which 85 are refrigerated. Every truck is serviced after 12,000 kilometres or
every four months, whichever comes first. Tyres are replaced when tread depth falls below 3 millimetres.
Drivers must complete a walk-around inspection checklist in the mobile app before every trip; a trip
cannot be started in the dispatch system until the checklist is submitted.

## 7. Driver policies
Drivers may drive for at most nine hours in a day and must take a 30-minute break after every four and a
half hours of driving. Overnight halts are allowed only at the 26 approved rest stops listed in the
dispatch app. Drivers receive a fuel card with a daily limit of 18,000 rupees; spending above the limit
is blocked automatically and must be requested through the regional control room.

## 8. Technology platform
Shipment tracking runs on an event-driven platform. GPS pings from trucks arrive every 30 seconds and are
stored for 180 days. The customer portal shows estimated arrival times that are recalculated every two
minutes. The platform's availability target is 99.9 percent per month, and planned maintenance windows
happen on the first Sunday of every month between 2 am and 4 am.

## 9. Data retention and privacy
Customer invoices are retained for eight years to meet tax rules. Driver location history older than 180
days is deleted automatically. Access to customer personal data requires a ticket approved by the data
protection officer, and every access is logged. Backups are encrypted and stored in a second region,
with a restore drill performed every quarter.

## 10. Finance and performance
In the last financial year Orion's revenue was 940 crore rupees. Quarterly revenue grew 18 percent in the
most recent quarter, driven mainly by a new cold-chain contract with a vaccine distributor in Chennai.
Fuel is the largest cost, at about 34 percent of operating expenses. The board's target is to raise the
on-time delivery rate from 91 percent to 95 percent by the end of next year.

## 11. Sustainability
Orion plans to convert 60 electric trucks into its urban delivery fleet by 2028, starting with Pune and
Hyderabad. Warehouses in Pune and Indore already run rooftop solar installations that cover around 40
percent of their daytime electricity needs. Route optimisation reduced empty return trips by 12 percent
last year.

## 12. Training and onboarding
New warehouse staff complete a five-day induction that covers safety, scanning equipment and the cold-chain
standards. Engineers joining the technology team shadow the on-call rotation for one full cycle before
taking pages themselves. All employees must complete the annual anti-bribery course by the end of March.
