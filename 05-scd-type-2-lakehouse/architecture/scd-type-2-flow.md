# SCD Type 2 Flow

## 1. Initial Load

For a new customer, create a row with:

- Business key: `customer_id`
- Surrogate key: deterministic version hash
- Effective start: source effective date
- Effective end: `9999-12-31`
- Current flag: `true`

## 2. Change Detection

Silver compares a canonical hash of customer name, email, city, state, and customer segment. Only hash differences create attribute-change versions.

## 3. Duplicate Handling

Source rows with the same customer and effective date are ranked by `last_modified`. Only the latest record enters the timeline. If an exact row repeats but has no timestamp difference, it creates no extra version.

## 4. Multiple Changes in One Batch

A customer is grouped by business key and source events are sorted by effective date and modification timestamp. The timeline processor then generates one version per distinct sequential attribute state.

Example:

- January 10: Consumer in Austin
- February 15: Consumer in Dallas
- March 1: Premium in Dallas

This yields three versions: Austin Consumer, Dallas Consumer, and Dallas Premium.

## 5. Expiration

When a changed or deleted event becomes effective, the previous version ends on the day before the event. The previous version's current flag becomes false.

## 6. Deleted Records

A source row with `is_deleted=true` expires the active version. It does not insert a normal customer attribute version, and no current row remains for that customer.

## 7. Late-Arriving Changes

A backdated event for an existing customer is grouped into the same timeline. A rebuild of affected customer IDs reorders all source events and existing effective periods. Unaffected customers remain unchanged.

## 8. Idempotency

The natural version key and deterministic surrogate key prevent reruns from creating duplicate versions. The Delta MERGE uses customer ID, effective start date, and attribute hash to match reconstructed versions. The source batch ID is audit-only and is not part of the identity.

## 9. Final State

At batch completion:

- Exactly one current version exists for each active customer.
- Deleted customers have no current version.
- No customer has overlapping effective periods.
- Historical versions remain queryable.
- Replaying the batch produces the same effective periods and surrogate keys.
