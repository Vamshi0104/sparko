# Public release checklist

This checklist gates changing the repository from private to public. It is
incomplete until the owner confirms the legal and public contact fields.

## Owner decisions required

- [x] Copyright holder: Vamshi Krishna Madhavan
- [ ] Copyright year: 2026
- [x] Approved license: Apache License 2.0
- [x] Source and binary redistribution rights confirmed
- [ ] Employer or client restrictions reviewed
- [x] Public support email: vamshi-madhavan@outlook.com
- [x] Private security contact: vamshi-madhavan@outlook.com
- [x] Repository owner and URL confirmed

## Files and privacy

- [x] `.private/`, virtual environments, build output and credentials are ignored
- [ ] Exact public file list reviewed with `git status --short`
- [ ] Secret and private-path scans pass on the staged candidate
- [ ] No local evidence, customer data or credentials are included
- [ ] Third-party license inventory is complete

## Quality and release controls

- [ ] Final license and NOTICE are installed
- [ ] Public branding and package identities are final
- [ ] Documentation claims match verified compatibility evidence
- [ ] Benchmarks identify workload, runtime and limitations
- [ ] Clean-checkout build and tests pass
- [ ] Release branch or tag is reviewed locally
- [ ] Publication workflows remain approval-gated
- [ ] Owner explicitly approves repository visibility change

Until every unchecked gate is complete, keep the repository private.
