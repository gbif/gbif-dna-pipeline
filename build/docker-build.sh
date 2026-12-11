#!/bin/bash -e
# Builds and pushes the Docker image of a module, tagged with the Maven version.
#
#   build/docker-build.sh <module> <is-release> <version> [platform]
#
# Uses <module>/docker/Dockerfile with <module>/target/<module>-<version>.jar (the shaded or Spring Boot jar).
# Release builds also move the "latest" tag. Branch and PR builds pass their branch-qualified version
# (e.g. 1.4-MY-BRANCH-SNAPSHOT, see Jenkinsfile), so they never overwrite the dev images.

MODULE=$1
IS_M2RELEASEBUILD=$2
POM_VERSION=$3
BUILD_PLATFORM=${4:-${DOCKER_BUILD_PLATFORM:-}}

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODULE_DIR="${ROOT_DIR}/${MODULE}"

if [[ -z "${MODULE}" || ! -f "${MODULE_DIR}/docker/Dockerfile" ]]; then
  echo "Usage: $0 <module> <is-release> <version> [platform]; ${MODULE_DIR}/docker/Dockerfile not found"
  exit 1
fi

# For manual use: detect the version from the module pom
if [[ -z "${POM_VERSION}" ]]; then
  POM_VERSION=$(mvn -f "${MODULE_DIR}/pom.xml" -q help:evaluate -Dexpression=project.version -DforceStdout | tr -d '\r\n')
  echo "Detected version: ${POM_VERSION}"
fi

JAR_NAME=${MODULE}-${POM_VERSION}.jar
if [[ ! -f "${MODULE_DIR}/target/${JAR_NAME}" ]]; then
  echo "ERROR: ${MODULE_DIR}/target/${JAR_NAME} not found; build the module first (mvn package)"
  exit 1
fi

IMAGE=docker.gbif.org/${MODULE}:${POM_VERSION}
IMAGE_LATEST=docker.gbif.org/${MODULE}:latest

PLATFORM_ARG=""
if [[ -n "${BUILD_PLATFORM}" ]]; then
  PLATFORM_ARG="--platform=${BUILD_PLATFORM}"
fi

echo "Building Docker image: ${IMAGE}"
docker build ${PLATFORM_ARG} -f "${MODULE_DIR}/docker/Dockerfile" "${MODULE_DIR}" --build-arg JAR_FILE=${JAR_NAME} -t "${IMAGE}"

echo "Pushing Docker image to the repository"
docker push "${IMAGE}"
if [[ $IS_M2RELEASEBUILD = true ]]; then
  echo "Updated latest tag pointing to the newly released ${IMAGE}"
  docker tag "${IMAGE}" "${IMAGE_LATEST}"
  docker push "${IMAGE_LATEST}"
fi

echo "Removing local Docker image: ${IMAGE}"
docker rmi -f "${IMAGE}" || true
if [[ $IS_M2RELEASEBUILD = true ]]; then
  docker rmi -f "${IMAGE_LATEST}" || true
fi
