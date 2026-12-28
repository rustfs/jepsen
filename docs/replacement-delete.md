# [Delete during replacement](https://github.com/rustfs/rustfs/issues/9918)

```shell
--workload replacement-heal-delete --topology 4x1 --pools 1 \
  --concurrency 4 --faults none --time-limit 120 --key-count 512
```

This workload includes its own drive fault. It needs a Linux test host with a
private mount namespace per node and permission to mount tmpfs. It stops node
four and mounts a clean temporary filesystem over its test drive before
restarting it. Teardown removes the overlay. All DELETEs target distinct
existing keys. At least one successful delete must be bracketed by checks of
the healing marker on that same replacement. The admin recovery record must
confirm completion for the exact slot, then all four nodes independently
report drive health, byte-exact survivors and 404 responses for deleted keys.

The marker verifies overlap with a rebuild. It cannot resolve the precise
instant when the healer listed an individual object. The corresponding Rust
unit test is still needed for that specific interleaving.
