#!/bin/bash -e

PR="$1"
REPO="$2"

if [ "$REPO" == "" ]; then
    REPO="infinispan/infinispan"
fi

function parse_issues() {
    # Strip HTML comments before matching: the PR template's
    # "<!--- Closes: #00000 -->" placeholder must not be parsed as a real
    # reference. perl -0777 slurps the whole input so comments spanning
    # several lines are removed too, and an unterminated comment hides the
    # rest of the text, just like GitHub's renderer. Requiring at least one
    # digit also ignores empty references such as "Closes: #".
    echo "$1" | perl -0777 -pe 's/<!--.*?-->//gs; s/<!--.*\z//gs' | grep -i -P -o "(close|closes|closed|resolve|resolves|resolved|fixes|fixed):? #[[:digit:]]+" | cut -d '#' -f 2 | sort -n
}

if [ "$PR" != "" ]; then
    PR_JSON=$(gh api "/repos/$REPO/pulls/$PR")
    PR_BODY=$(echo "$PR_JSON" | jq -r .body)
    PR_MERGE_COMMIT_SHA=$(echo "$PR_JSON" | jq -r .merge_commit_sha)

    ISSUES=$(parse_issues "$PR_BODY")
    if [ "$ISSUES" == "" ]; then
        COMMIT_JSON=$(gh api "/repos/$REPO/commits/$PR_MERGE_COMMIT_SHA")
        COMMIT_MESSAGE=$(echo "$COMMIT_JSON" | jq -r .commit.message)

        ISSUES=$(parse_issues "$COMMIT_MESSAGE")
    fi

    for i in $ISSUES; do
        echo "$i"
    done
fi
