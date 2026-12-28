#!/bin/bash -e
# Publishes the npm modules (@gbif/dna-lookup, @gbif/dna-identification) to the npm registry,
# versioned from the Maven version. Both share the reactor's one version, because the Jenkins release
# runs with -DprocessAllModules=true.
#
#   build/npm-publish.sh <is-release> <maven-version>
#
# Env: NPM_REGISTRY   registry URL: https://repository.gbif.org/repository/snapshots-npm/ or .../releases-npm/
#      MAVEN_SETTINGS  colon separated settings.xml files to take the Nexus login from: the <server> Maven deploys
#                      with, gbif-deploy for snapshots and gbif-release for releases (NPM_SERVER_ID overrides it).
#                      Jenkins provides the files with configFileProvider, credentials injected.
#      NPM_USER / NPM_PASSWORD  instead of MAVEN_SETTINGS
#      NPM_DRY_RUN=true  only show what would be published
#      NPM_ONLY_MODULE=<module>  publish just that module (e.g. gbif-dna-identification-js), to retry one that failed
#                      after an earlier module of the same release was already published
#
# package.json and package-lock.json keep the placeholder version 0.0.0-development in git; the version is set here
# and both are restored after:
#   release 1.4            -> 1.4.0                                 dist-tag latest
#   snapshot 1.4-SNAPSHOT  -> 1.4.0-snapshot.20261215103000         dist-tag snapshot
#   branch 1.4-FOO-SNAPSHOT-> 1.4.0-foo-snapshot.20261215103000     dist-tag snapshot-foo
# Run after the Maven build: it uses the Node that frontend-maven-plugin installed into each module's node/.

IS_RELEASE=$1
MAVEN_VERSION=$2

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Every npm module in the reactor. The Jenkinsfile passes only <is-release> and <maven-version>, so
# adding one here is all it takes.
MODULES=(gbif-dna-lookup-js gbif-dna-identification-js)

# A release cannot republish a version, so a retry after a partial failure must skip what already went out
if [[ -n "${NPM_ONLY_MODULE}" ]]; then
  if [[ ! " ${MODULES[*]} " == *" ${NPM_ONLY_MODULE} "* ]]; then
    echo "ERROR: NPM_ONLY_MODULE=${NPM_ONLY_MODULE} is not one of: ${MODULES[*]}"
    exit 1
  fi
  MODULES=("${NPM_ONLY_MODULE}")
fi

if [[ -z "${MAVEN_VERSION}" || -z "${NPM_REGISTRY}" ]]; then
  echo "Usage: NPM_REGISTRY=... MAVEN_SETTINGS=settings.xml $0 <is-release> <maven-version>"
  exit 1
fi

# Prints "<username>\n<password>" of a <server> in a settings.xml (comments dropped, XML entities and ${env.X} resolved)
server_credentials() {
  local file=$1 id=$2
  tr '\n\r\t' '   ' < "${file}" | awk -v id="${id}" '
    function unxml(v) {
      gsub(/^[ ]+|[ ]+$/, "", v)
      gsub(/&lt;/, "<", v); gsub(/&gt;/, ">", v); gsub(/&quot;/, "\"", v); gsub(/&apos;/, "\047", v); gsub(/&amp;/, "\\&", v)
      if (v ~ /^\$\{env\.[A-Za-z_][A-Za-z0-9_]*\}$/) v = ENVIRON[substr(v, 7, length(v) - 7)]
      return v
    }
    function tag(block, name,   s) {
      if (!match(block, "<" name ">[^<]*</" name ">")) return ""
      s = substr(block, RSTART + length(name) + 2, RLENGTH - 2 * length(name) - 5)
      return unxml(s)
    }
    {
      text = $0
      # drop comments, which may hold whole <server> entries
      while ((a = index(text, "<!--")) > 0) {
        b = index(substr(text, a + 4), "-->")
        text = substr(text, 1, a - 1) (b > 0 ? substr(text, a + 4 + b + 2) : "")
      }
      n = split(text, chunks, "</server>")
      for (c = 1; c <= n; c++) {
        # the part after the last <server> of the chunk is one server entry
        i = 0; rest = chunks[c]
        while ((p = index(rest, "<server>")) > 0) { i += p; rest = substr(rest, p + 1) }
        if (i == 0) continue
        block = substr(chunks[c], i)
        if (tag(block, "id") == id) { print tag(block, "username"); print tag(block, "password"); exit }
      }
    }'
}

if [[ -z "${NPM_USER}" || -z "${NPM_PASSWORD}" ]]; then
  SERVER_ID=${NPM_SERVER_ID:-$([[ ${IS_RELEASE} = true ]] && echo gbif-release || echo gbif-deploy)}
  IFS=: read -r -a SETTINGS_FILES <<< "${MAVEN_SETTINGS}"
  for f in "${SETTINGS_FILES[@]}"; do
    [[ -f "${f}" ]] || continue
    CREDS=$(server_credentials "${f}" "${SERVER_ID}")
    NPM_USER=$(sed -n 1p <<< "${CREDS}")
    NPM_PASSWORD=$(sed -n 2p <<< "${CREDS}")
    [[ -n "${NPM_USER}" && -n "${NPM_PASSWORD}" ]] && break
  done
  if [[ -z "${NPM_USER}" || -z "${NPM_PASSWORD}" ]]; then
    echo "ERROR: no username/password for server ${SERVER_ID} in MAVEN_SETTINGS, and no NPM_USER/NPM_PASSWORD"
    exit 1
  fi
  if [[ "${NPM_PASSWORD}" == \{*\} ]]; then
    echo "ERROR: the password of server ${SERVER_ID} is encrypted (settings-security.xml); pass NPM_USER/NPM_PASSWORD"
    exit 1
  fi
  echo "Using the Nexus login of Maven server ${SERVER_ID}"
fi

# 1.4 -> 1.4.0, 1.4.2 -> 1.4.2
BASE=${MAVEN_VERSION%%-*}
QUALIFIER=${MAVEN_VERSION#"${BASE}"}
IFS=. read -r MAJOR MINOR PATCH <<< "${BASE}"
SEMVER_BASE="${MAJOR}.${MINOR:-0}.${PATCH:-0}"

if [[ ${IS_RELEASE} = true ]]; then
  if [[ -n "${QUALIFIER}" ]]; then
    echo "ERROR: release version ${MAVEN_VERSION} has a qualifier"
    exit 1
  fi
  NPM_VERSION=${SEMVER_BASE}
  DIST_TAG=latest
else
  if [[ "${QUALIFIER}" != *-SNAPSHOT ]]; then
    echo "ERROR: ${MAVEN_VERSION} is not a snapshot; pass is-release=true for releases"
    exit 1
  fi
  # -FOO-BAR-SNAPSHOT -> foo-bar (empty for a plain -SNAPSHOT)
  BRANCH=$(echo "${QUALIFIER#-}" | sed 's/-\{0,1\}SNAPSHOT$//' | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9-]/-/g')
  TIMESTAMP=$(date -u +%Y%m%d%H%M%S)
  NPM_VERSION="${SEMVER_BASE}-${BRANCH:+${BRANCH}-}snapshot.${TIMESTAMP}"
  DIST_TAG="snapshot${BRANCH:+-${BRANCH}}"
fi

REGISTRY=${NPM_REGISTRY%/}/
NPMRC=$(mktemp)

# npm version rewrites both files; put them back as committed. One trap for every module, registered
# before the first is touched, so an error part way through the loop still restores all of them.
cleanup() {
  rm -f "${NPMRC}"
  for m in "${MODULES[@]}"; do
    for f in package.json package-lock.json; do
      [[ -f "${ROOT_DIR}/${m}/${f}.bak" ]] && mv -f "${ROOT_DIR}/${m}/${f}.bak" "${ROOT_DIR}/${m}/${f}"
    done
  done
  return 0
}
trap cleanup EXIT

# Nexus takes basic auth; the token never appears on a command line
{
  echo "registry=${REGISTRY}"
  echo "@gbif:registry=${REGISTRY}"
  echo "//${REGISTRY#*://}:_auth=$(printf '%s:%s' "${NPM_USER}" "${NPM_PASSWORD}" | base64 | tr -d '\n')"
  echo "always-auth=true"
} > "${NPMRC}"

for MODULE in "${MODULES[@]}"; do
  MODULE_DIR="${ROOT_DIR}/${MODULE}"
  [[ -f "${MODULE_DIR}/package.json" ]] || { echo "No ${MODULE}/package.json, skipping"; continue; }

  # Node from frontend-maven-plugin; fall back to one on the PATH for manual use. Its directory goes first
  # on PATH too: npm runs lifecycle scripts (prepublishOnly -> tsc) through a shell that looks up `node`.
  if [[ -x "${MODULE_DIR}/node/node" ]]; then
    NPM=(env "PATH=${MODULE_DIR}/node:${PATH}"
         "${MODULE_DIR}/node/node" "${MODULE_DIR}/node/node_modules/npm/bin/npm-cli.js")
  else
    NPM=(npm)
  fi

  for f in package.json package-lock.json; do cp "${MODULE_DIR}/${f}" "${MODULE_DIR}/${f}.bak"; done

  PACKAGE_NAME=$(cd "${MODULE_DIR}" && "${NPM[@]}" pkg get name | tr -d '"')

  cd "${MODULE_DIR}"
  "${NPM[@]}" version "${NPM_VERSION}" --no-git-tag-version --allow-same-version > /dev/null
  echo "Publishing ${PACKAGE_NAME}@${NPM_VERSION} (dist-tag ${DIST_TAG}) to ${REGISTRY}"
  # prepublishOnly rebuilds dist
  "${NPM[@]}" publish --userconfig "${NPMRC}" --registry "${REGISTRY}" --tag "${DIST_TAG}" ${NPM_DRY_RUN:+--dry-run}
  cd "${ROOT_DIR}"
done
