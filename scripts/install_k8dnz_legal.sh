set -euo pipefail

MODE="dry-run"
case "${1:-}" in
  ""|--dry-run) MODE="dry-run" ;;
  --apply) MODE="apply" ;;
  *) printf 'Usage: bash scripts/install_k8dnz_legal.sh [--dry-run|--apply]\n' >&2; exit 2 ;;
esac

command -v cargo >/dev/null 2>&1 || { printf 'error: cargo is required\n' >&2; exit 1; }
command -v ruby >/dev/null 2>&1 || { printf 'error: ruby is required\n' >&2; exit 1; }
command -v cmp >/dev/null 2>&1 || { printf 'error: cmp is required\n' >&2; exit 1; }

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

if [ ! -f Cargo.toml ]; then
  printf 'error: %s does not look like the K8DNZ repository root\n' "$REPO_ROOT" >&2
  exit 1
fi

STAGE="$(mktemp -d "${TMPDIR:-/tmp}/k8dnz-legal.XXXXXX")"
trap 'rm -rf "$STAGE"' EXIT INT TERM

STATUS_FILE="$STAGE/README_STATUS.md"
LICENSE_FILE="$STAGE/LICENSE"
MIT_FILE="$STAGE/LICENSE-MIT"
APACHE_FILE="$STAGE/LICENSE-APACHE"
NOTICE_FILE="$STAGE/NOTICE"
DISCLAIMER_FILE="$STAGE/DISCLAIMER.md"

cat > "$STATUS_FILE" <<'EOF_STATUS'
<!-- K8DNZ-STATUS-NOTICE:BEGIN -->
> [!IMPORTANT]
> **Development status: paused.** Active development on K8DNZ is currently paused while project development is focused on **RustyOnions**. K8DNZ remains an experimental research prototype and is not production-ready or independently security-audited. Its compression, decompression, round-trip fidelity, data-integrity, compatibility, performance, and resource-use behavior are not guaranteed for every input, build, configuration, or failure condition. Do not use K8DNZ as the only copy or archive of important data. Keep independently verified backups and verify reconstructed output with cryptographic hashes or another independent integrity mechanism.
<!-- K8DNZ-STATUS-NOTICE:END -->
EOF_STATUS

cat > "$LICENSE_FILE" <<'EOF_LICENSE'
K8DNZ is licensed, at your option, under either of the following licenses:

* Apache License, Version 2.0, in LICENSE-APACHE
* MIT License, in LICENSE-MIT

SPDX-License-Identifier: MIT OR Apache-2.0

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in K8DNZ by you is licensed under the same dual-license terms,
without additional terms or conditions.
EOF_LICENSE

cat > "$MIT_FILE" <<'EOF_MIT'
MIT License

Copyright (c) 2026 Stevan White

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
EOF_MIT

cat > "$APACHE_FILE" <<'EOF_APACHE'
                                 Apache License
                           Version 2.0, January 2004
                        http://www.apache.org/licenses/

   TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION

   1. Definitions.

      "License" shall mean the terms and conditions for use, reproduction,
      and distribution as defined by Sections 1 through 9 of this document.

      "Licensor" shall mean the copyright owner or entity authorized by
      the copyright owner that is granting the License.

      "Legal Entity" shall mean the union of the acting entity and all
      other entities that control, are controlled by, or are under common
      control with that entity. For the purposes of this definition,
      "control" means (i) the power, direct or indirect, to cause the
      direction or management of such entity, whether by contract or
      otherwise, or (ii) ownership of fifty percent (50%) or more of the
      outstanding shares, or (iii) beneficial ownership of such entity.

      "You" (or "Your") shall mean an individual or Legal Entity
      exercising permissions granted by this License.

      "Source" form shall mean the preferred form for making modifications,
      including but not limited to software source code, documentation
      source, and configuration files.

      "Object" form shall mean any form resulting from mechanical
      transformation or translation of a Source form, including but
      not limited to compiled object code, generated documentation,
      and conversions to other media types.

      "Work" shall mean the work of authorship, whether in Source or
      Object form, made available under the License, as indicated by a
      copyright notice that is included in or attached to the work
      (an example is provided in the Appendix below).

      "Derivative Works" shall mean any work, whether in Source or Object
      form, that is based on (or derived from) the Work and for which the
      editorial revisions, annotations, elaborations, or other modifications
      represent, as a whole, an original work of authorship. For the purposes
      of this License, Derivative Works shall not include works that remain
      separable from, or merely link (or bind by name) to the interfaces of,
      the Work and Derivative Works thereof.

      "Contribution" shall mean any work of authorship, including
      the original version of the Work and any modifications or additions
      to that Work or Derivative Works thereof, that is intentionally
      submitted to Licensor for inclusion in the Work by the copyright owner
      or by an individual or Legal Entity authorized to submit on behalf of
      the copyright owner. For the purposes of this definition, "submitted"
      means any form of electronic, verbal, or written communication sent
      to the Licensor or its representatives, including but not limited to
      communication on electronic mailing lists, source code control systems,
      and issue tracking systems that are managed by, or on behalf of, the
      Licensor for the purpose of discussing and improving the Work, but
      excluding communication that is conspicuously marked or otherwise
      designated in writing by the copyright owner as "Not a Contribution."

      "Contributor" shall mean Licensor and any individual or Legal Entity
      on behalf of whom a Contribution has been received by Licensor and
      subsequently incorporated within the Work.

   2. Grant of Copyright License. Subject to the terms and conditions of
      this License, each Contributor hereby grants to You a perpetual,
      worldwide, non-exclusive, no-charge, royalty-free, irrevocable
      copyright license to reproduce, prepare Derivative Works of,
      publicly display, publicly perform, sublicense, and distribute the
      Work and such Derivative Works in Source or Object form.

   3. Grant of Patent License. Subject to the terms and conditions of
      this License, each Contributor hereby grants to You a perpetual,
      worldwide, non-exclusive, no-charge, royalty-free, irrevocable
      (except as stated in this section) patent license to make, have made,
      use, offer to sell, sell, import, and otherwise transfer the Work,
      where such license applies only to those patent claims licensable
      by such Contributor that are necessarily infringed by their
      Contribution(s) alone or by combination of their Contribution(s)
      with the Work to which such Contribution(s) was submitted. If You
      institute patent litigation against any entity (including a
      cross-claim or counterclaim in a lawsuit) alleging that the Work
      or a Contribution incorporated within the Work constitutes direct
      or contributory patent infringement, then any patent licenses
      granted to You under this License for that Work shall terminate
      as of the date such litigation is filed.

   4. Redistribution. You may reproduce and distribute copies of the
      Work or Derivative Works thereof in any medium, with or without
      modifications, and in Source or Object form, provided that You
      meet the following conditions:

      (a) You must give any other recipients of the Work or
          Derivative Works a copy of this License; and

      (b) You must cause any modified files to carry prominent notices
          stating that You changed the files; and

      (c) You must retain, in the Source form of any Derivative Works
          that You distribute, all copyright, patent, trademark, and
          attribution notices from the Source form of the Work,
          excluding those notices that do not pertain to any part of
          the Derivative Works; and

      (d) If the Work includes a "NOTICE" text file as part of its
          distribution, then any Derivative Works that You distribute must
          include a readable copy of the attribution notices contained
          within such NOTICE file, excluding those notices that do not
          pertain to any part of the Derivative Works, in at least one
          of the following places: within a NOTICE text file distributed
          as part of the Derivative Works; within the Source form or
          documentation, if provided along with the Derivative Works; or,
          within a display generated by the Derivative Works, if and
          wherever such third-party notices normally appear. The contents
          of the NOTICE file are for informational purposes only and
          do not modify the License. You may add Your own attribution
          notices within Derivative Works that You distribute, alongside
          or as an addendum to the NOTICE text from the Work, provided
          that such additional attribution notices cannot be construed
          as modifying the License.

      You may add Your own copyright statement to Your modifications and
      may provide additional or different license terms and conditions
      for use, reproduction, or distribution of Your modifications, or
      for any such Derivative Works as a whole, provided Your use,
      reproduction, and distribution of the Work otherwise complies with
      the conditions stated in this License.

   5. Submission of Contributions. Unless You explicitly state otherwise,
      any Contribution intentionally submitted for inclusion in the Work
      by You to the Licensor shall be under the terms and conditions of
      this License, without any additional terms or conditions.
      Notwithstanding the above, nothing herein shall supersede or modify
      the terms of any separate license agreement you may have executed
      with Licensor regarding such Contributions.

   6. Trademarks. This License does not grant permission to use the trade
      names, trademarks, service marks, or product names of the Licensor,
      except as required for reasonable and customary use in describing the
      origin of the Work and reproducing the content of the NOTICE file.

   7. Disclaimer of Warranty. Unless required by applicable law or
      agreed to in writing, Licensor provides the Work (and each
      Contributor provides its Contributions) on an "AS IS" BASIS,
      WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
      implied, including, without limitation, any warranties or conditions
      of TITLE, NON-INFRINGEMENT, MERCHANTABILITY, or FITNESS FOR A
      PARTICULAR PURPOSE. You are solely responsible for determining the
      appropriateness of using or redistributing the Work and assume any
      risks associated with Your exercise of permissions under this License.

   8. Limitation of Liability. In no event and under no legal theory,
      whether in tort (including negligence), contract, or otherwise,
      unless required by applicable law (such as deliberate and grossly
      negligent acts) or agreed to in writing, shall any Contributor be
      liable to You for damages, including any direct, indirect, special,
      incidental, or consequential damages of any character arising as a
      result of this License or out of the use or inability to use the
      Work (including but not limited to damages for loss of goodwill,
      work stoppage, computer failure or malfunction, or any and all
      other commercial damages or losses), even if such Contributor
      has been advised of the possibility of such damages.

   9. Accepting Warranty or Additional Liability. While redistributing
      the Work or Derivative Works thereof, You may choose to offer,
      and charge a fee for, acceptance of support, warranty, indemnity,
      or other liability obligations and/or rights consistent with this
      License. However, in accepting such obligations, You may act only
      on Your own behalf and on Your sole responsibility, not on behalf
      of any other Contributor, and only if You agree to indemnify,
      defend, and hold each Contributor harmless for any liability
      incurred by, or claims asserted against, such Contributor by reason
      of your accepting any such warranty or additional liability.

   END OF TERMS AND CONDITIONS

   APPENDIX: How to apply the Apache License to your work.

      To apply the Apache License to your work, attach the following
      boilerplate notice, with the fields enclosed by brackets "[]"
      replaced with your own identifying information. (Don't include
      the brackets!)  The text should be enclosed in the appropriate
      comment syntax for the file format. We also recommend that a
      file or class name and description of purpose be included on the
      same "printed page" as the copyright notice for easier
      identification within third-party archives.

   Copyright [yyyy] [name of copyright owner]

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
EOF_APACHE

cat > "$NOTICE_FILE" <<'EOF_NOTICE'
K8DNZ
Copyright 2026 Stevan White

K8DNZ is an experimental deterministic algorithmic data-compression and codec
research project.

The project was conceived, initiated, directed, architected, integrated,
tested, and maintained under the leadership of Stevan White. Stevan White is
the project creator and principal human author, designer, maintainer,
integrator, and final decision-maker.

ChatGPT, provided by OpenAI, supplied the overwhelming majority of the
AI-assisted development support. Grok, provided by xAI, and Gemini, provided
by Google, supplied smaller and more limited amounts of additional assistance.
That assistance included software drafting, implementation planning, code
generation, debugging, review, documentation, test design, architectural
analysis, and refinement.

AI-generated or AI-assisted material was development input. It may have been
accepted, modified, combined, tested, rejected, or rewritten. The human
maintainer retained final responsibility for project direction, integration,
testing, and publication. No AI provider reviewed, certified, sponsored,
guaranteed, or endorsed K8DNZ, and no AI provider is represented as a
copyright owner, maintainer, legal guarantor, or project sponsor.

Third-party software, datasets, test corpora, assets, and other materials, if
present, remain subject to their respective licenses, notices, terms, and
attribution requirements.

This NOTICE is informational and attributional only. It does not modify the
MIT License or Apache License 2.0, and it does not impose additional license
restrictions.
EOF_NOTICE

cat > "$DISCLAIMER_FILE" <<'EOF_DISCLAIMER'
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
EOF_DISCLAIMER

render_readme() {
  ruby - "$1" "$STATUS_FILE" "$2" <<'RUBY'
input_path, status_path, output_path = ARGV
status = File.binread(status_path).sub(/\z/, "\n")
text = File.exist?(input_path) ? File.binread(input_path) : "# K8DNZ / The Cadence Project (Rust)\n"
start_marker = "<!-- K8DNZ-STATUS-NOTICE:BEGIN -->"
end_marker = "<!-- K8DNZ-STATUS-NOTICE:END -->"
if text.include?(start_marker) || text.include?(end_marker)
  unless text.include?(start_marker) && text.include?(end_marker)
    abort "README contains only one K8DNZ status marker"
  end
  pattern = /#{Regexp.escape(start_marker)}.*?#{Regexp.escape(end_marker)}\n*/m
  text = text.sub(pattern, status + "\n")
else
  text = status + "\n" + text.sub(/\A\s*/, "")
end
File.binwrite(output_path, text)
RUBY
}

render_cargo() {
  ruby - "$1" "$2" "$3" "$4" <<'RUBY'
input_path, output_path, section_name, prefer_workspace_raw = ARGV
prefer_workspace = prefer_workspace_raw == "true"
text = File.binread(input_path)
newline = text.include?("\r\n") ? "\r\n" : "\n"
lines = text.split(/(?<=\n)/, -1)
heading = "[#{section_name}]"
start = lines.index { |line| line.strip == heading }
if start.nil?
  addition = []
  addition << "" unless text.empty? || text.end_with?("\n")
  addition << heading
  if section_name == "workspace.package"
    addition << 'license = "MIT OR Apache-2.0"'
    addition << 'authors = ["Stevan White"]'
  else
    addition << (prefer_workspace ? "license.workspace = true" : 'license = "MIT OR Apache-2.0"')
    addition << (prefer_workspace ? "authors.workspace = true" : 'authors = ["Stevan White"]')
  end
  rendered = text
  rendered += newline unless rendered.empty? || rendered.end_with?("\n")
  rendered += addition.reject(&:empty?).join(newline) + newline
  File.binwrite(output_path, rendered)
  exit
end
finish = lines.length
((start + 1)...lines.length).each do |i|
  if lines[i].strip.match?(/^\[[^\]]+\]$/)
    finish = i
    break
  end
end
section = lines[(start + 1)...finish]
license_idx = nil
license_workspace_idx = nil
authors_idx = nil
authors_workspace_idx = nil
section.each_with_index do |line, idx|
  stripped = line.strip
  license_idx = idx if stripped.match?(/^license\s*=/)
  license_workspace_idx = idx if stripped.match?(/^license\.workspace\s*=/)
  authors_idx = idx if stripped.match?(/^authors\s*=/)
  authors_workspace_idx = idx if stripped.match?(/^authors\.workspace\s*=/)
end
if license_idx && license_workspace_idx
  abort "#{input_path}: both license and license.workspace are present in #{heading}"
end
if authors_idx && authors_workspace_idx
  abort "#{input_path}: both authors and authors.workspace are present in #{heading}"
end
insertions = []
if section_name == "workspace.package"
  if license_workspace_idx
    abort "#{input_path}: workspace.package cannot inherit license.workspace"
  elsif license_idx
    value = section[license_idx].split("=", 2)[1].to_s.strip
    abort "#{input_path}: existing workspace license is #{value}, expected MIT OR Apache-2.0" unless value == '"MIT OR Apache-2.0"'
  else
    insertions << 'license = "MIT OR Apache-2.0"'
  end
  if authors_workspace_idx
    abort "#{input_path}: workspace.package cannot inherit authors.workspace"
  elsif authors_idx
    line = section[authors_idx]
    abort "#{input_path}: multiline authors arrays are not supported safely" unless line.include?("[") && line.include?("]")
    unless line.include?('"Stevan White"')
      prefix, rest = line.split("[", 2)
      body, suffix = rest.split("]", 2)
      body = body.strip
      body = body.empty? ? '"Stevan White"' : body.sub(/\s*\z/, '') + ', "Stevan White"'
      section[authors_idx] = "#{prefix}[#{body}]#{suffix}"
    end
  else
    insertions << 'authors = ["Stevan White"]'
  end
else
  if license_idx
    value = section[license_idx].split("=", 2)[1].to_s.strip
    abort "#{input_path}: existing package license is #{value}, expected MIT OR Apache-2.0" unless value == '"MIT OR Apache-2.0"'
  elsif license_workspace_idx
    value = section[license_workspace_idx].split("=", 2)[1].to_s.strip
    abort "#{input_path}: license.workspace must be true" unless value == "true"
  else
    insertions << (prefer_workspace ? "license.workspace = true" : 'license = "MIT OR Apache-2.0"')
  end
  if authors_idx
    line = section[authors_idx]
    abort "#{input_path}: multiline authors arrays are not supported safely" unless line.include?("[") && line.include?("]")
    unless line.include?('"Stevan White"')
      prefix, rest = line.split("[", 2)
      body, suffix = rest.split("]", 2)
      body = body.strip
      body = body.empty? ? '"Stevan White"' : body.sub(/\s*\z/, '') + ', "Stevan White"'
      section[authors_idx] = "#{prefix}[#{body}]#{suffix}"
    end
  elsif authors_workspace_idx
    value = section[authors_workspace_idx].split("=", 2)[1].to_s.strip
    abort "#{input_path}: authors.workspace must be true" unless value == "true"
  else
    insertions << (prefer_workspace ? "authors.workspace = true" : 'authors = ["Stevan White"]')
  end
end
unless insertions.empty?
  while !section.empty? && section.last.strip.empty?
    section.pop
  end
  section << newline unless section.empty? && lines[start].end_with?("\n")
  insertions.each { |entry| section << entry + newline }
  section << newline if finish < lines.length && !lines[finish].strip.empty?
end
lines[(start + 1)...finish] = section
File.binwrite(output_path, lines.join)
RUBY
}

render_package_json() {
  command -v node >/dev/null 2>&1 || { printf 'error: node is required because package.json files were discovered\n' >&2; exit 1; }
  node - "$1" "$2" <<'NODE'
const fs = require('fs');
const input = process.argv[2];
const output = process.argv[3];
const raw = fs.readFileSync(input, 'utf8');
const data = JSON.parse(raw);
if (data.license && data.license !== 'MIT OR Apache-2.0') {
  throw new Error(`${input}: existing npm license is ${JSON.stringify(data.license)}, expected MIT OR Apache-2.0`);
}
data.license = 'MIT OR Apache-2.0';
if (data.author === undefined || data.author === null || data.author === '') {
  data.author = 'Stevan White';
}
fs.writeFileSync(output, JSON.stringify(data, null, 2) + '\n');
NODE
}

cargo metadata --no-deps --format-version 1 > "$STAGE/cargo-metadata.json"

CARGO_LIST="$STAGE/cargo-manifests.list"
ruby -rjson -rpathname - "$STAGE/cargo-metadata.json" "$REPO_ROOT" > "$CARGO_LIST" <<'RUBY'
metadata_path, root = ARGV
m = JSON.parse(File.read(metadata_path))
workspace_ids = m.fetch("workspace_members").to_h { |id| [id, true] }
paths = m.fetch("packages").select { |p| workspace_ids[p.fetch("id")] }.map { |p| Pathname.new(p.fetch("manifest_path")).relative_path_from(Pathname.new(root)).to_s }.sort
paths.each { |path| puts path }
RUBY

NPM_LIST="$STAGE/npm-manifests.list"
find . \
  -type d \( -name .git -o -name target -o -name node_modules -o -name dist -o -name build -o -name vendor -o -name third_party -o -name .license-backups \) -prune -o \
  -type f -name package.json -print | sed 's#^\./##' | LC_ALL=C sort > "$NPM_LIST"

DOC_ROOTS="$STAGE/document-roots.list"
{
  printf '.\n'
  while IFS= read -r manifest; do
    [ -n "$manifest" ] || continue
    dirname "$manifest"
  done < "$CARGO_LIST"
  while IFS= read -r manifest; do
    [ -n "$manifest" ] || continue
    dirname "$manifest"
  done < "$NPM_LIST"
} | LC_ALL=C sort -u > "$DOC_ROOTS"

CARGO_COUNT="$(grep -c . "$CARGO_LIST" || true)"
NPM_COUNT="$(grep -c . "$NPM_LIST" || true)"
DOC_ROOT_COUNT="$(grep -c . "$DOC_ROOTS" || true)"

PLAN_TARGETS=()
PLAN_SOURCES=()
PLAN_LABELS=()
UNCHANGED_COUNT=0

add_plan() {
  target="$1"
  source="$2"
  label="$3"
  if [ -f "$target" ] && cmp -s "$target" "$source"; then
    UNCHANGED_COUNT=$((UNCHANGED_COUNT + 1))
    return
  fi
  PLAN_TARGETS[${#PLAN_TARGETS[@]}]="$target"
  PLAN_SOURCES[${#PLAN_SOURCES[@]}]="$source"
  PLAN_LABELS[${#PLAN_LABELS[@]}]="$label"
}

README_RENDERED="$STAGE/README.md"
render_readme README.md "$README_RENDERED"
if [ -f README.md ]; then
  add_plan README.md "$README_RENDERED" "readme:update"
else
  add_plan README.md "$README_RENDERED" "readme:create"
fi

GITIGNORE_RENDERED="$STAGE/.gitignore"
if [ -f .gitignore ]; then
  cat .gitignore > "$GITIGNORE_RENDERED"
else
  : > "$GITIGNORE_RENDERED"
fi
if ! grep -Fxq '/.license-backups/' "$GITIGNORE_RENDERED"; then
  if [ -s "$GITIGNORE_RENDERED" ] && [ -n "$(tail -c 1 "$GITIGNORE_RENDERED" 2>/dev/null || true)" ]; then
    printf '\n' >> "$GITIGNORE_RENDERED"
  fi
  printf '/.license-backups/\n' >> "$GITIGNORE_RENDERED"
fi
if [ -f .gitignore ]; then
  add_plan .gitignore "$GITIGNORE_RENDERED" "gitignore:update"
else
  add_plan .gitignore "$GITIGNORE_RENDERED" "gitignore:create"
fi

ROOT_CARGO_STAGE="$STAGE/Cargo.root.workspace.toml"
render_cargo Cargo.toml "$ROOT_CARGO_STAGE" workspace.package false
ROOT_IS_PACKAGE=false
if grep -Fxq 'Cargo.toml' "$CARGO_LIST"; then
  ROOT_IS_PACKAGE=true
  ROOT_CARGO_PACKAGE_STAGE="$STAGE/Cargo.root.package.toml"
  render_cargo "$ROOT_CARGO_STAGE" "$ROOT_CARGO_PACKAGE_STAGE" package true
  ROOT_CARGO_STAGE="$ROOT_CARGO_PACKAGE_STAGE"
fi
add_plan Cargo.toml "$ROOT_CARGO_STAGE" "cargo:update"

while IFS= read -r manifest; do
  [ -n "$manifest" ] || continue
  [ "$manifest" = "Cargo.toml" ] && continue
  safe_name="$(printf '%s' "$manifest" | tr '/ ' '__')"
  rendered="$STAGE/$safe_name"
  render_cargo "$manifest" "$rendered" package true
  add_plan "$manifest" "$rendered" "cargo:update"
done < "$CARGO_LIST"

while IFS= read -r manifest; do
  [ -n "$manifest" ] || continue
  safe_name="$(printf '%s' "$manifest" | tr '/ ' '__')"
  rendered="$STAGE/$safe_name.rendered"
  render_package_json "$manifest" "$rendered"
  add_plan "$manifest" "$rendered" "npm:update"
done < "$NPM_LIST"

while IFS= read -r root; do
  [ -n "$root" ] || continue
  if [ "$root" = "." ]; then
    prefix=""
  else
    prefix="$root/"
  fi
  for spec in \
    "LICENSE|$LICENSE_FILE" \
    "LICENSE-MIT|$MIT_FILE" \
    "LICENSE-APACHE|$APACHE_FILE" \
    "NOTICE|$NOTICE_FILE" \
    "DISCLAIMER.md|$DISCLAIMER_FILE"
  do
    name="${spec%%|*}"
    source="${spec#*|}"
    target="${prefix}${name}"
    if [ -f "$target" ]; then
      label="legal-doc:update"
    else
      label="legal-doc:create"
    fi
    add_plan "$target" "$source" "$label"
  done
done < "$DOC_ROOTS"

printf 'K8DNZ legal installer — mode: %s\n' "$MODE"
printf 'Repository: %s\n' "$REPO_ROOT"
printf 'Cargo packages discovered: %s\n' "$CARGO_COUNT"
printf 'npm packages discovered: %s\n' "$NPM_COUNT"
printf 'Document roots: %s\n\n' "$DOC_ROOT_COUNT"

if [ "${#PLAN_TARGETS[@]}" -eq 0 ]; then
  printf 'No changes required. The repository already matches the requested legal setup.\n'
  exit 0
fi

idx=0
while [ "$idx" -lt "${#PLAN_TARGETS[@]}" ]; do
  printf '[%s] %s\n' "${PLAN_LABELS[$idx]}" "${PLAN_TARGETS[$idx]}"
  idx=$((idx + 1))
done

if [ "$MODE" = "dry-run" ]; then
  printf '\nDry run only. No files were changed.\n'
  printf 'Run with --apply to install the planned changes.\n'
  exit 0
fi

STAMP="$(date +%Y%m%d_%H%M%S)"
BACKUP_ROOT="$REPO_ROOT/.license-backups/$STAMP"
BACKED_UP=()
CREATED=()

rollback() {
  printf 'Validation failed. Restoring files from this installer run.\n' >&2
  i=0
  while [ "$i" -lt "${#CREATED[@]}" ]; do
    rm -f -- "${CREATED[$i]}"
    i=$((i + 1))
  done
  i=0
  while [ "$i" -lt "${#BACKED_UP[@]}" ]; do
    rel="${BACKED_UP[$i]}"
    mkdir -p -- "$(dirname -- "$rel")"
    cp -p -- "$BACKUP_ROOT/$rel" "$rel"
    i=$((i + 1))
  done
}

idx=0
while [ "$idx" -lt "${#PLAN_TARGETS[@]}" ]; do
  target="${PLAN_TARGETS[$idx]}"
  source="${PLAN_SOURCES[$idx]}"
  if [ -e "$target" ]; then
    mkdir -p -- "$BACKUP_ROOT/$(dirname -- "$target")"
    cp -p -- "$target" "$BACKUP_ROOT/$target"
    BACKED_UP[${#BACKED_UP[@]}]="$target"
  else
    CREATED[${#CREATED[@]}]="$target"
  fi
  mkdir -p -- "$(dirname -- "$target")"
  cp -- "$source" "$target"
  idx=$((idx + 1))
done

VALIDATION_OK=true

if ! cargo metadata --no-deps --format-version 1 >/dev/null; then
  printf 'error: cargo metadata validation failed\n' >&2
  VALIDATION_OK=false
fi

while IFS= read -r manifest; do
  [ -n "$manifest" ] || continue
  if ! node -e 'JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"))' "$manifest" >/dev/null; then
    printf 'error: invalid JSON after update: %s\n' "$manifest" >&2
    VALIDATION_OK=false
  fi
done < "$NPM_LIST"

while IFS= read -r root; do
  [ -n "$root" ] || continue
  if [ "$root" = "." ]; then
    prefix=""
  else
    prefix="$root/"
  fi
  for spec in \
    "LICENSE|$LICENSE_FILE" \
    "LICENSE-MIT|$MIT_FILE" \
    "LICENSE-APACHE|$APACHE_FILE" \
    "NOTICE|$NOTICE_FILE" \
    "DISCLAIMER.md|$DISCLAIMER_FILE"
  do
    name="${spec%%|*}"
    source="${spec#*|}"
    if ! cmp -s "${prefix}${name}" "$source"; then
      printf 'error: installed legal document differs from template: %s\n' "${prefix}${name}" >&2
      VALIDATION_OK=false
    fi
  done
done < "$DOC_ROOTS"

if ! grep -Fq '<!-- K8DNZ-STATUS-NOTICE:BEGIN -->' README.md || ! grep -Fq '<!-- K8DNZ-STATUS-NOTICE:END -->' README.md; then
  printf 'error: README status notice markers are missing\n' >&2
  VALIDATION_OK=false
fi

VERIFY_ROOT="$STAGE/verify-root.toml"
render_cargo Cargo.toml "$VERIFY_ROOT" workspace.package false
if [ "$ROOT_IS_PACKAGE" = true ]; then
  VERIFY_ROOT_PACKAGE="$STAGE/verify-root-package.toml"
  render_cargo "$VERIFY_ROOT" "$VERIFY_ROOT_PACKAGE" package true
  VERIFY_ROOT="$VERIFY_ROOT_PACKAGE"
fi
if ! cmp -s Cargo.toml "$VERIFY_ROOT"; then
  printf 'error: root Cargo.toml update is not idempotent\n' >&2
  VALIDATION_OK=false
fi

while IFS= read -r manifest; do
  [ -n "$manifest" ] || continue
  [ "$manifest" = "Cargo.toml" ] && continue
  safe_name="$(printf '%s' "$manifest" | tr '/ ' '__')"
  verify="$STAGE/verify-$safe_name"
  render_cargo "$manifest" "$verify" package true
  if ! cmp -s "$manifest" "$verify"; then
    printf 'error: Cargo manifest update is not idempotent: %s\n' "$manifest" >&2
    VALIDATION_OK=false
  fi
done < "$CARGO_LIST"

while IFS= read -r manifest; do
  [ -n "$manifest" ] || continue
  safe_name="$(printf '%s' "$manifest" | tr '/ ' '__')"
  verify="$STAGE/verify-$safe_name.json"
  render_package_json "$manifest" "$verify"
  if ! cmp -s "$manifest" "$verify"; then
    printf 'error: npm manifest update is not idempotent: %s\n' "$manifest" >&2
    VALIDATION_OK=false
  fi
done < "$NPM_LIST"

VERIFY_README="$STAGE/verify-README.md"
render_readme README.md "$VERIFY_README"
if ! cmp -s README.md "$VERIFY_README"; then
  printf 'error: README update is not idempotent\n' >&2
  VALIDATION_OK=false
fi

if [ "$VALIDATION_OK" != true ]; then
  rollback
  exit 1
fi

printf '\nInstallation complete.\n'
if [ "${#BACKED_UP[@]}" -gt 0 ]; then
  printf 'Backups: %s\n' "$BACKUP_ROOT"
else
  printf 'Backups: none required; only new files were created\n'
fi
printf 'Validation: cargo metadata, document integrity, manifest syntax, and idempotence passed\n'
