#!/usr/bin/env bash
# Rewrites the dev.neilmason dependency versions in this repo's README and docs install
# snippets to the latest release on Maven Central, so they never go stale between releases.
# Run daily by .github/workflows/update-versions.yml; safe to run locally too.
set -euo pipefail

latest() {
	curl -fsSL "https://repo1.maven.org/maven2/dev/neilmason/$1/maven-metadata.xml" \
		| sed -n 's:.*<release>\(.*\)</release>.*:\1:p'
}

# update <artifactId> <file>... -- rewrites both the Gradle form
# (dev.neilmason:<artifactId>:<version>) and the Maven form (<artifactId>..</artifactId>
# followed by <version>..</version>) in each file.
update() {
	local artifact=$1
	shift
	local version
	version=$(latest "$artifact")
	if [[ -z $version ]]; then
		echo "No release found on Maven Central for $artifact" >&2
		exit 1
	fi
	for file in "$@"; do
		ARTIFACT=$artifact VERSION=$version perl -0777 -pi -e '
			s{(dev\.neilmason:\Q$ENV{ARTIFACT}\E:)[^\x27"\s]+}{${1}$ENV{VERSION}}g;
			s{(<artifactId>\Q$ENV{ARTIFACT}\E</artifactId>\s*<version>)[^<]+(</version>)}{${1}$ENV{VERSION}${2}}g;
		' "$file"
	done
	echo "$artifact -> $version"
}

cd "$(git rev-parse --show-toplevel)"
pages=connectrpc-spring-docs/src/main/antora/modules/ROOT/pages

# README.md is generated from README.adoc (connectrpc-spring-docs), so both are updated
# together and stay identical.
update connectrpc-spring-core README.md "$pages/README.adoc"
update connectrpc-spring-boot-starter "$pages/getting-started.adoc"
