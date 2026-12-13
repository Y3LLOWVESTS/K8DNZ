# K8DNZ — M7a Color-Field Characterization

Reference model: fixed-v1
Reference checkpoint: c984b5a
Research phase: M7
Milestone: M7a
Status: Mathematical specification; regression pending

## 1. Objective

Characterize the exact dependencies, symmetries and
reachable alphabets of the existing frustum color field.

Do not change the established motion, geometry, emissions,
descriptor formats or color-field implementation.

## 2. Effective hue coordinate

Define:

Q = 2^32
H = Q / 2
W = 5 * Q / 4096

D(j,N) = floor(Q * j / (4 * N))

B(j,N) = 128 + floor(127 * j / N)

h = (p + D(j,N) + W * t + s) mod Q

The temporal term may equivalently reduce t modulo 4096
before multiplication.

At a fixed height, angular position, time and seed enter
through one effective scalar hue coordinate.

These quantities are not independent color dimensions.

## 3. Exact coordinate equivalences

For a fixed height:

F(p,j,N,t,s) = F(p,j,N,0,s + W*t)

F(p,j,N,t,s) = F(0,j,N,t,s + p)

F(p,j,N,t,s) = F(p+d,j,N,t,s-d)

All phase and seed additions are modulo Q.

Consequently, changing the initial hue seed can compensate
for changes in the sampling angle and time.

These identities concern the color-field function.
They do not imply that changing the actual orbital timing
preserves the mechanical trajectory.

## 4. Height-dependent alphabet

At integer brightness b:

128 <= b <= 255

Define:

K_b = 6*b

Each of the six hue sectors has b quantized states.

A canonical hue rank is:

k = floor(K_b*h/Q)

where:

0 <= k < K_b

The exact rank interval is:

I_k = [ceil(k*Q/K_b), ceil((k+1)*Q/K_b))

The intervals partition the complete Q-unit hue domain.

Each interval has either floor(Q/K_b) or ceil(Q/K_b)
integer hue values.

The color associated with a rank uniquely identifies
its position around the six-sector spectrum.

The antipodal sample is its channelwise complement
relative to brightness b.

Therefore each rank identifies one ordered antipodal pair.

The exact pair alphabet at brightness b is 6*b.

## 5. Combined surface alphabet

Brightness can be recovered from either RGB sample:

b = max(red, green, blue)

Thus alphabets corresponding to distinct brightness
levels cannot overlap.

All 128 integer brightness levels are attainable.

The combined surface alphabet is:

K_surface = sum(6*b, b=128..255)

K_surface = 147072

This is approximately 17.17 bits of selection capacity.

The lower rim has 768 possible pairs.
The upper rim has 1530 possible pairs.

The combined surface alphabet is not the emission alphabet.

Under fixed-v1, only the authorized upper-rim landing
samples become emitted color pairs.

## 6. Reference climb brightness multiplicity

The reference climb has N=128.

For j=0:

B(0,128) = 128

For 1 <= j <= 128:

B(j,128) = 127+j

The 129 climb states therefore contain 128 distinct
brightness levels.

Brightness 128 occurs at j=0 and j=1.

Every brightness from 129 through 255 occurs once.

At j=0 and j=1, compensating the height-dependent hue
displacement produces identical color alphabets.

The color sample alone therefore cannot always identify
the unique height of its sampling location.

## 7. Exact temporal coverage

The color field advances by:

W = 5 * Q / 4096

Because gcd(5,4096)=1, the 4096 temporal offsets
visit every point of a uniformly spaced hue lattice.

The lattice spacing is:

g = Q/4096 = 1048576

A brightness-b hue interval has width approximately:

Q/(6*b)

For every supported brightness:

6*b <= 1530 < 4096

Therefore every hue-rank interval is wider than the
temporal lattice spacing.

For any fixed surface angle, height and seed, one complete
4096-tick period visits every color rank at that height.

Each rank occurs either:

floor(4096/(6*b))

or:

ceil(4096/(6*b))

times per complete temporal period.

If r = 4096 mod (6*b), exactly r ranks have the higher
multiplicity when r is nonzero.

This theorem concerns unrestricted temporal sampling
at a fixed surface coordinate.

The actual emitted sequence is additionally constrained
by the mechanical cadence period.

## 8. Antipodal symmetry

At the same height and time:

F(p+H) = b*ones - F(p)

where ones is the RGB vector (1,1,1).

For each channel:

A+C = b

The antipodal pair is therefore determined entirely
by one RGB sample and the brightness.

The second sample contributes no additional independent
information at a fixed height.

## 9. Temporal symmetry and exact period

After 2048 ticks, the hue advances by:

2048*W = 5*Q/2 = H mod Q

Thus:

F(p,t+2048) = F(p+H,t)

An ordered antipodal pair is swapped after 2048 ticks.

After 4096 ticks, it repeats exactly.

No valid antipodal pair is equal to its own swapped pair:
one channel of each RGB color is zero and one is b,
where b is positive.

Any smaller fundamental temporal period would divide
4096 and therefore divide 2048.

That would contradict the half-period swap.

The exact fundamental temporal period is consequently
4096 ticks for the current field.

This does not imply that the mechanically sampled
emission period is always 4096 emissions.

## 10. Even and odd field components

Define doubled integer components:

E2(p) = F(p) + F(p+H)

O2(p) = F(p) - F(p+H)

Then:

E2(p+H) = E2(p)

O2(p+H) = -O2(p)

The original samples are recovered by:

F(p) = (E2(p)+O2(p))/2

F(p+H) = (E2(p)-O2(p))/2

For fixed-v1:

E2(p) = (b,b,b)

The symmetric component is constant at a fixed height.

All angular and temporal variation occurs through the
antisymmetric component.

M7b will investigate whether a nonconstant symmetric
component provides an appropriate mathematical extension.

No floating-point arithmetic is required for these
decompositions.

## 11. Verification protocol

The M7a integration suite checks:

- Every one of the 147072 surface hue-rank intervals.
- First and last integer hue of every interval.
- The hue immediately preceding every interval.
- Uniqueness within each brightness level.
- Uniqueness across brightness levels.
- Exact reference climb brightness multiplicity.
- Phase, time and seed equivalences.
- Full temporal coverage at all 128 brightness levels.
- Temporal occurrence multiplicities.
- Antipodal color symmetry.
- Half-period color swapping.
- Full-period recurrence.
- Doubled integer even/odd decomposition.
- Height aliasing at the repeated brightness level.

The tests use the existing color_at implementation.

The exhaustive interval count concerns quantization cells.
The tests do not enumerate all 2^32 raw hues individually.

The interval equations provide the complete-domain proof;
the tests check boundary behavior and implementation
agreement.

## 12. Acceptance criteria

The six new M7a integration tests must pass.

The complete workspace regression must pass.

No existing golden output may change.

No production source modifications are required.

The benchmark remains intentionally ignored in the
ordinary workspace test run.

## 13. Research conclusion

The existing field has exact and tractable mathematics.

Its constraints arise from the selected color law,
not from the fixed frustum geometry or the requirement
that both dots remain antipodal.

A single scalar hue drives both sampled colors.

The constant symmetric component is a principal
restriction of the current field.

Whether a richer field can increase useful sequence
capacity while retaining efficient inversion remains
an open research question.

No general-purpose compression improvement is claimed.

