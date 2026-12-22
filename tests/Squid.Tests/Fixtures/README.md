# Phase 7 compatibility fixtures

These archives were captured with the Phase 7 Release assemblies before the Phase 8 schema changes. Keep them as fixed inputs to `MigrationTests.fs`. Do not regenerate them with the current writer.

Both archives contain one durable `items` set with table version 1, `id` as the key selector, and `Codec.int32` for both key and row. The rows are 1, 2 and 3.

- `phase7` is a standalone `SQB1` backup of one transaction.
- `phase7-cluster` is a three-member `SQB2` backup. Commands and replies use `Codec.int32`. Request `11111111-1111-1111-1111-111111111111` wrote 1 and returned 2. Session `22222222-2222-2222-2222-222222222222` submitted 2, 3 and -1. It acknowledged sequence 1. Sequence 2 returned 6 and sequence 3 was rejected with `negative`.
