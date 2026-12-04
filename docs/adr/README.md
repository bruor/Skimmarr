# Architecture Decision Records (ADRs)

This directory records key architectural and operational decisions in Skimmarr so future changes preserve intentional design invariants and do not re-introduce previously solved bottlenecks.

## Index

| ADR | Title | Status |
| :--- | :--- | :--- |
| [0001](0001-s3-transport-and-sliding-read-buffer.md) | S3 Transport Isolation, Streaming Sliding Read Buffer, and NAS Staging FD Reuse | Accepted |

## Guidelines

- Check existing ADRs before modifying S3 transport settings, read buffering, client grace/multi-head isolation, or storage staging behavior.
- Add a new numbered ADR (`NNNN-short-title.md`) whenever introducing or reversing a major architectural decision, and update the index above.
