set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

export LC_ALL=C

mkdir -p artifacts/runs/p4 target

run=$(mktemp -d "$repo/artifacts/runs/p4/viewer.XXXXXX")

mkdir -p "$run/export" "$run/tmp"

export CARGO_TARGET_DIR="$repo/target"
export TMPDIR="$run/tmp"

unset UPDATE_GOLDENS

shasum -a 256 -c \
    docs/vision-evidence-m7j/m7j6/reproduction-inputs.sha256 \
    > "$run/source-preflight.txt"

cargo run --frozen \
    -p k8dnz-core \
    --example vision_visual_export \
    -- "$run/export" \
    | tee "$run/export-summary.txt"

for gate in \
    P4_MOTION_CHECKS=132349 \
    P4_FRAMES=36 \
    P4_FIELD_FRAMES=144 \
    P4_SURFACE_POINTS=304128 \
    P4_LANDING_CHECKS=40 \
    P4_INTEGER_EXPORT=PASS
do
    grep -Fxq "$gate" "$run/export-summary.txt"
done

(
    cd "$run/export"

    shasum -a 256 -c \
        "$repo/docs/vision-evidence-p4/p4.1/export-sha256.txt"
)

awk -v dir="$run/export" '
{
    print

    if ($0 == "<script id=\"export-marker\"></script>") {
        markers++

        names[1] = "geometry"
        names[2] = "frames"
        names[3] = "surface"

        for (i = 1; i <= 3; i++) {
            name = names[i]
            file = dir "/" name ".csv"

            printf "<script id=\"%s-data\" type=\"text/plain\">\n", name

            while ((result = getline line < file) > 0) {
                if (line ~ /[<>]/) exit 1

                print line
            }

            if (result < 0) exit 1

            close(file)

            print "</script>"
        }
    }
}
END {
    if (markers != 1) exit 1
}
' research/vision/p4/viewer.html \
    > "$run/vision.html"

test -s "$run/vision.html"

shasum -a 256 -c \
    docs/vision-evidence-m7j/m7j6/reproduction-inputs.sha256 \
    > "$run/source-postflight.txt"

printf '\nP4_EXPORT_REFERENCE_HASHES=PASS\n'
printf 'P4_VIEWER_PACKAGE=PASS\n'
printf 'P4_PRODUCTION_SOURCE_CHANGES=0\n'
printf 'P4_VIEWER_BROWSER_VERIFICATION=PENDING\n'
printf 'P4_VIEWER=%s\n' "$run/vision.html"

if command -v open >/dev/null 2>&1; then
    open "$run/vision.html"
fi
