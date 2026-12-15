@Library('gbif-common-jenkins-pipelines') _

// Modules with a Docker image (see build/docker-build.sh and <module>/docker/Dockerfile)
def DOCKER_MODULES = ['gbif-dna-spark', 'gbif-dna-spark-hbase', 'gbif-dna-ws']

// Maven settings (Config File Provider ids); they hold the Nexus logins, also used to publish the npm package
def GLOBAL_MAVEN_SETTINGS = 'org.jenkinsci.plugins.configfiles.maven.GlobalMavenSettingsConfig1387378707709'
def MAVEN_SETTINGS = 'org.jenkinsci.plugins.configfiles.maven.MavenSettingsConfig1396361652540'

// npm package gbif-dna-lookup-js (@gbif/dna-lookup), published by build/npm-publish.sh with the Nexus login of the
// Maven <server> gbif-deploy (snapshots) or gbif-release (releases)
def NPM_SNAPSHOTS_REGISTRY = 'https://repository.gbif.org/repository/snapshots-npm/'
def NPM_RELEASES_REGISTRY = 'https://repository.gbif.org/repository/releases-npm/'

pipeline {
  agent any
  tools {
    maven 'Maven 3.9.9'
    jdk 'OpenJDK17'
  }
  options {
    buildDiscarder(logRotator(numToKeepStr: '5'))
    skipStagesAfterUnstable()
    timestamps()
    disableConcurrentBuilds()
  }
  triggers {
    snapshotDependencies()
  }
  parameters {
    separator(name: "release_separator", sectionHeader: "Release Main Project Parameters")
    booleanParam(name: 'RELEASE', defaultValue: false, description: 'Do a Maven release')
    string(name: 'RELEASE_VERSION', defaultValue: '', description: 'Release version (optional)')
    string(name: 'DEVELOPMENT_VERSION', defaultValue: '', description: 'Development version (optional)')
    booleanParam(name: 'DRY_RUN_RELEASE', defaultValue: false, description: 'Dry Run Maven release')
  }
  environment {
    POM_VERSION = readMavenPom().getVersion()
  }
  stages {

    stage('Validate') {
      when {
        allOf {
          expression { params.RELEASE }
          not { branch 'main' }
        }
      }
      steps {
        script {
          error('Releases are only allowed from the main branch.')
        }
      }
    }

    stage('Setup') {
      when {
        not { expression { params.RELEASE } }
      }
      steps {
        script {
          // Branch and PR builds (e.g. BRANCH_NAME=feature/x or PR-12) get a branch-qualified version, workspace
          // only and never committed, so their artifacts and images don't overwrite the dev snapshots:
          // 1.4-SNAPSHOT -> 1.4-FEATURE-X-SNAPSHOT. dev and main keep the version as checked in.
          if (env.BRANCH_NAME && env.BRANCH_NAME != 'dev' && env.BRANCH_NAME != 'main') {
            def suffix = env.BRANCH_NAME.replaceAll('[^a-zA-Z0-9.-]', '-').toUpperCase()
            sh """
              BASE_VERSION=\$(mvn help:evaluate -Dexpression=project.version -q -DforceStdout | sed 's/-SNAPSHOT//')
              mvn -B versions:set -DnewVersion=\${BASE_VERSION}-${suffix}-SNAPSHOT -DgenerateBackupPoms=false -DprocessAllModules=true
            """
          }
          env.VERSION = sh(returnStdout: true, script: 'mvn help:evaluate -Dexpression=project.version -q -DforceStdout').trim()
          echo "Building version ${env.VERSION}"
        }
      }
    }

    stage('Maven build and deploy') {
      when {
        not { expression { params.RELEASE } }
      }
      steps {
        withMaven(
            globalMavenSettingsConfig: GLOBAL_MAVEN_SETTINGS,
            mavenSettingsConfig: MAVEN_SETTINGS,
            traceability: true) {
                script {
                  if (env.CHANGE_FORK != null) {
                    // PRs from forks run untrusted code: build and test only, no Nexus deploy
                    sh 'mvn -B -U clean verify dependency:analyze'
                  } else {
                    // every branch and same-repo PR deploys its own (branch-qualified) snapshot
                    sh 'mvn -B -U clean deploy dependency:analyze'
                  }
                }
              }
      }
    }

    stage('Build and push Docker images') {
      when {
        allOf {
          not { expression { params.RELEASE } }
          // no registry push for untrusted fork PRs
          expression { env.CHANGE_FORK == null }
        }
      }
      steps {
        script {
          DOCKER_MODULES.each { module ->
            // values passed as env vars, not interpolated into the shell command
            withEnv(["DOCKER_MODULE=${module}"]) {
              sh 'build/docker-build.sh "$DOCKER_MODULE" false "$VERSION"'
            }
          }
        }
      }
    }

    stage('Publish npm snapshot') {
      when {
        allOf {
          not { expression { params.RELEASE } }
          // dev and main only: branch and PR builds just build and test the package
          anyOf { branch 'dev'; branch 'main' }
        }
      }
      steps {
        // the settings files as withMaven gets them, server credentials injected
        configFileProvider([
            configFile(fileId: MAVEN_SETTINGS, variable: 'USER_SETTINGS_XML'),
            configFile(fileId: GLOBAL_MAVEN_SETTINGS, variable: 'GLOBAL_SETTINGS_XML')]) {
          withEnv(["NPM_REGISTRY=${NPM_SNAPSHOTS_REGISTRY}"]) {
            sh 'MAVEN_SETTINGS="$USER_SETTINGS_XML:$GLOBAL_SETTINGS_XML" build/npm-publish.sh false "$VERSION"'
          }
        }
      }
    }

    stage('Maven release') {
      when {
        allOf {
          expression { params.RELEASE };
          branch 'main';
        }
      }
      environment {
        RELEASE_ARGS = utils.createReleaseArgs(params.RELEASE_VERSION, params.DEVELOPMENT_VERSION, params.DRY_RUN_RELEASE)
      }
      steps {
        withMaven(
          globalMavenSettingsConfig: GLOBAL_MAVEN_SETTINGS,
          mavenSettingsConfig: MAVEN_SETTINGS,
          traceability: true) {
            git(
                url: 'https://github.com/gbif/gbif-dna-pipeline.git',
                branch: 'main'
            )
            sh '''
              mvn -B -Dresume=false release:prepare release:perform $RELEASE_ARGS
              '''
          }
      }
    }

    stage('Docker release') {
      when {
        allOf {
          expression { params.RELEASE };
          not { expression { params.DRY_RUN_RELEASE } };
          branch 'main';
        }
      }
      environment {
        VERSION = utils.getReleaseVersion(params.RELEASE_VERSION, POM_VERSION)
      }
      steps {
        script {
          // release:prepare ran "clean verify" at the release version, leaving the release jars in <module>/target
          DOCKER_MODULES.each { module ->
            withEnv(["DOCKER_MODULE=${module}"]) {
              sh 'build/docker-build.sh "$DOCKER_MODULE" true "$VERSION"'
            }
          }
        }
      }
    }

    stage('npm release') {
      when {
        allOf {
          expression { params.RELEASE };
          not { expression { params.DRY_RUN_RELEASE } };
          branch 'main';
        }
      }
      environment {
        VERSION = utils.getReleaseVersion(params.RELEASE_VERSION, POM_VERSION)
      }
      steps {
        // release:prepare built the package at the release version; the script sets that version and republishes dist
        // the settings files as withMaven gets them, server credentials injected
        configFileProvider([
            configFile(fileId: MAVEN_SETTINGS, variable: 'USER_SETTINGS_XML'),
            configFile(fileId: GLOBAL_MAVEN_SETTINGS, variable: 'GLOBAL_SETTINGS_XML')]) {
          withEnv(["NPM_REGISTRY=${NPM_RELEASES_REGISTRY}"]) {
            sh 'MAVEN_SETTINGS="$USER_SETTINGS_XML:$GLOBAL_SETTINGS_XML" build/npm-publish.sh true "$VERSION"'
          }
        }
      }
    }
  }

  post {
    success {
      echo 'Pipeline executed successfully!'
    }
    failure {
      echo 'Pipeline execution failed!'
    }
    cleanup {
      deleteDir()
    }
  }
}
