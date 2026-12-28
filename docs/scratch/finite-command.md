# Finite Command Output

## Command

```sh
for i in 1 2 3 4 5; do echo "step $i"; sleep 4; done; git rev-parse HEAD
```

## Output

```text
step 1
step 2
step 3
step 4
step 5
9bf6de50c1d53bd167345afb5e4a2b94cd8fc355
```

## Result

- **Exit code:** 0
- **Approximate duration:** ~20 seconds
