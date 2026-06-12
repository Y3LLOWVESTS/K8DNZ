# K8DNZ Experimental Software Disclaimer

## Status and scope

K8DNZ is a paused, experimental research project exploring deterministic,
algorithmic data compression, reconstruction, cadence-driven generation,
program-only artifacts, residual representations, and related codec concepts.
It is under development, incomplete, not production-ready, and not
independently security-audited.

The software, documentation, examples, tests, reports, notes, blueprints,
benchmarks, recipes, artifacts, and experimental results are provided **AS IS**
and **AS AVAILABLE**, without warranties or guarantees of any kind. This
document is informational and does not modify, restrict, or add conditions to
the MIT License or Apache License 2.0.

## No guarantee of losslessness or data preservation

K8DNZ is not guaranteed to be lossless except for a particular mode, build,
configuration, input, and execution where exact reconstruction has actually
been verified. A successful test, demonstration, fixture, golden case, or
round trip proves only the conditions that were tested. It does not prove
correctness for every input, platform, compiler, version, failure mode, or
future revision.

No guarantee is made concerning:

- decompression correctness or round-trip fidelity;
- data integrity, completeness, ordering, or preservation;
- compression ratio, artifact size, or storage efficiency;
- determinism across unsupported versions, platforms, or configurations;
- format stability, forward compatibility, or backward compatibility;
- resistance to malformed, adversarial, truncated, or corrupted input;
- resistance to decompression bombs, resource-exhaustion attacks, or denial of service;
- memory consumption, CPU consumption, storage use, latency, or runtime;
- portability, availability, reliability, security, or fitness for any purpose;
- continued maintenance, support, updates, or compatibility.

Defects or misuse may produce corrupted output, truncated output, incorrect
output, unrecoverable data, excessive memory allocation, excessive CPU or disk
consumption, crashes, hangs, denial of service, incompatibility between
versions, or other losses.

## Required user safeguards

Do not use K8DNZ as the only copy, backup, archive, or recovery mechanism for
important, irreplaceable, confidential, regulated, production, or safety-
critical data.

Users should, at minimum:

1. keep independent, verified backups of every original input;
2. preserve the original data until reconstruction has been independently verified;
3. compare reconstructed output byte-for-byte with the original;
4. verify output with a cryptographic hash or another independent integrity mechanism;
5. test the exact build, recipe, configuration, platform, and workflow before relying on it;
6. apply strict resource limits and isolation when processing untrusted input;
7. conduct independent code, security, format, and operational review before deployment.

## Experimental measurements and claims

Compression percentages, timing figures, search results, artifact sizes,
program-only demonstrations, exact-replay results, and other measurements are
experimental observations from particular runs. They are not promises,
warranties, universal results, or proof of superiority over other codecs.
Results may be affected by target selection, configuration, implementation,
measurement method, retained metadata, hardware, software versions, and other
conditions.

Nothing in the repository should be interpreted as a verified claim that an
algorithm, representation, or technique is novel, patentable, patent-free,
non-infringing, standardized, production-safe, or free of third-party
intellectual-property concerns. Independent legal and technical review is the
user's responsibility.

## Documentation, plans, and AI assistance

Notes, TODO files, blueprints, comments, architectural proposals, and future
plans may be speculative, outdated, incomplete, internally inconsistent, or
wrong. They do not guarantee that a feature exists, works, will be completed,
or will remain compatible.

The project includes substantial AI-assisted development input. AI-generated
material can contain subtle defects, insecure patterns, fabricated
assumptions, incorrect explanations, licensing mistakes, and incomplete edge-
case handling. Human review and testing reduce risk but do not eliminate it.
No AI provider certifies, sponsors, guarantees, or endorses this project.

## Third-party materials

Third-party libraries, software, reference implementations, datasets, text
corpora, fixtures, model files, and assets retain their own licenses, notices,
terms, warranties, and restrictions. The K8DNZ license applies only to material
for which the K8DNZ licensors have authority to grant rights. Users are
responsible for identifying and complying with all applicable third-party
terms.

## Responsibility and limitation

Use, modification, distribution, testing, and deployment are undertaken at the
user's own risk. Users are solely responsible for deciding whether K8DNZ is
appropriate for a particular purpose and for complying with applicable laws,
regulations, contracts, security requirements, data-governance duties, and
backup obligations.

To the maximum extent permitted by applicable law, the maintainers,
contributors, and AI providers disclaim responsibility for data loss, data
corruption, business interruption, lost profits, lost opportunities, hardware
or software damage, security incidents, claims by third parties, or any direct,
indirect, incidental, special, exemplary, punitive, or consequential loss
arising from use of or inability to use the project.
