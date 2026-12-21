// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Keep static words in clap_complete. Ask the hidden helper only for an
//! address, forwarding literal target options, never shell source or filters.

use std::fmt::Write;

use clap::Command;

pub(super) fn bash(script: String) -> String {
    // As with rocketmq-admin-cli, clap_complete 4.6 uses different encodings
    // for the hyphen in the executable name in its case labels and transitions.
    let script = script.replace("rocketmq__subcmd__rs__subcmd__", "rocketmq__rs__subcmd__");
    let script = script.replacen("_rocketmq__rs()", "_rocketmq_rs_static()", 1);
    format!("{script}\n{BASH}")
}

const BASH: &str = r#"_rocketmq__rs() {
    COMPREPLY=()
    _rocketmq_rs_online && return 0
    _rocketmq_rs_static "$@"
    if [[ ${COMP_WORDS[1]-} == set ]]; then
        local flag index hide_live= hide_rehearsal=
        for flag in "${COMP_WORDS[@]:2}"; do
            case "$flag" in
                --rehearse) hide_live=1 ;;
                --apply|--expect|--expect=*|--review|--review=*|--note|--note=*) hide_rehearsal=1 ;;
            esac
        done
        for index in "${!COMPREPLY[@]}"; do
            case "${COMPREPLY[index]}" in
                --apply|--expect|--review|--note) if [[ -n $hide_live ]]; then unset 'COMPREPLY[index]'; fi ;;
                --rehearse) if [[ -n $hide_rehearsal ]]; then unset 'COMPREPLY[index]'; fi ;;
            esac
        done
    fi
    # Only positional message targets enable --group. A recording path
    # can itself look like an object address.
    if [[ ${COMP_WORDS[1]-} == why || ${COMP_WORDS[1]-} == record ]]; then
        local i index message= hide_topic=
        for ((i=2; i<${#COMP_WORDS[@]}; i++)); do
            case "${COMP_WORDS[i]}" in
                --at|--context-file|-o|--directory|--group|--topic)
                    i=$((i+1))
                    if [[ ${COMP_WORDS[i]-} == = ]]; then i=$((i+1)); fi
                    while [[ ${COMP_WORDS[i+1]-} == : ]]; do i=$((i+2)); done
                    continue ;;
            esac
            if [[ ${COMP_WORDS[i]} =~ ^[\'\"]?([a-zA-Z0-9_.-]+:)?(broker|cluster|msg)/ ]]; then
                hide_topic=1
                if [[ ${BASH_REMATCH[2]} == msg && ${COMP_WORDS[i]#*msg/} != */* ]]; then message=1; fi
            fi
        done
        for index in "${!COMPREPLY[@]}"; do
            if [[ ( ${COMPREPLY[index]} == --topic && -n $hide_topic ) ||
                  ( ${COMPREPLY[index]} == --group && -z $message ) ]]; then
                unset 'COMPREPLY[index]'
            fi
        done
    fi
}

_rocketmq_rs_online() {
    local verb="${COMP_WORDS[1]}" word="${COMP_WORDS[COMP_CWORD]}" prev=$((COMP_CWORD - 1))
    local i flag value lead= scope= cluster= candidate escaped prefix
    local -a target=()
    if [[ $verb == watch && ${COMP_WORDS[2]-} == lag ]]; then return 1; fi
    # The recording directory for pack can look like a live address.
    if [[ $verb == record && ${COMP_WORDS[2]-} =~ ^[\'\"]?pack[\'\"]?$ ]]; then return 1; fi
    # Bash normally splits both prod:group/x and host:port at ':'.
    if [[ ${COMP_WORDS[prev]} == : && $prev -ge 3 ]]; then
        lead="${COMP_WORDS[prev-1]}:"
        word="$lead$word"
        prev=$((prev - 2))
    fi
    if [[ ${COMP_WORDS[prev]} == = && $prev -ge 2 ]]; then
        prev=$((prev - 1))
    fi
    if [[ $verb == record && $word == -* ]]; then return 1; fi
    if [[ ${COMP_WORDS[prev]} =~ ^[\'\"]?--group[\'\"]?$ || $word =~ ^[\'\"]?--group= ]]; then return 1; fi
    # A topic list takes an environment here. Do not fetch groups from
    # the ambient cluster while the user is choosing a context.
    if [[ $verb == ls && ${COMP_WORDS[2]-} == topics && ${COMP_WORDS[prev]} == --on ]]; then
        if [[ -z $lead && lab: == "$word"* ]]; then COMPREPLY+=(lab:); fi
        return 0
    fi
    case "${COMP_WORDS[prev]}" in
        --on) word="${word:-group/}" ;;
        -n|--namesrvAddr|--context|--context-file|--cluster|--where|--output|--max-calls|--topic|--fail-on) return 1 ;;
        --at|--until|--hold|--timeout|--interval) return 1 ;;
        -o|--directory|--every|--keep|--max-size) return 1 ;;
    esac
    # Only offer the static prefix. Never look up cluster names or message IDs.
    if [[ ( $verb == why || $verb == record ) && $word =~ ^([a-zA-Z0-9_.-]+:)?(cl[a-z]*|m[a-z]*)$ ]]; then
        for prefix in cluster/ msg/; do
            [[ $prefix == "${BASH_REMATCH[2]}"* ]] || continue
            candidate="${BASH_REMATCH[1]}$prefix"
            COMPREPLY+=("${candidate#"$lead"}")
            compopt -o nospace 2>/dev/null || :
            return 0
        done
    fi
    # An offline query must never consult live inventory. Check the full
    # line because the cursor can be before the recording selector.
    for flag in "${COMP_WORDS[@]:2}"; do
        if [[ $flag =~ ^[\'\"]?--at([\'\"]?$|=) ]]; then return 1; fi
        if [[ $verb == why && $flag =~ ^[\'\"]?--group([\'\"]?$|=) ]]; then return 1; fi
    done
    case "$verb:${COMP_WORDS[prev]}:${word#*:}" in
        get:--on:group/*|ls:--on:group/*) ;;
        *:--on:*) return 1 ;;
        get:*:topic/*|get:*:group/*|get:*:broker/*|refs:*:topic/*|refs:*:group/*|why:*:group/*) ;;
        why:*:broker/*)
            for flag in "${COMP_WORDS[@]:2}"; do
                if [[ $flag =~ ^[\'\"]?--topic([\'\"]?$|=) ]]; then return 1; fi
            done ;;
        wait:*:topic/*|wait:*:group/*|wait:*:broker/*|watch:*:topic/*|watch:*:group/*|watch:*:broker/*) ;;
        record:*:topic/*|record:*:group/*|record:*:broker/*) ;;
        *) return 1 ;;
    esac
    # No filename fallback on a missing target or a timed-out lookup.
    compopt +o default +o bashdefault 2>/dev/null || :
    for ((i=2; i<${#COMP_WORDS[@]}; i++)); do
        flag="${COMP_WORDS[i]}"
        if [[ $verb == record ]]; then
            # Collect the shared context from positional addresses only.
            # A directory can look like a second, prefixed address.
            case "$flag" in
                -o|--directory|--every|--keep|--max-size|--max-calls|--group)
                    i=$((i+1))
                    if [[ ${COMP_WORDS[i]-} == = ]]; then i=$((i+1)); fi
                    while [[ ${COMP_WORDS[i+1]-} == : ]]; do i=$((i+2)); done
                    continue ;;
            esac
            prefix=
            if [[ $flag =~ ^([a-zA-Z0-9][a-zA-Z0-9_.-]*:)(topic|group|broker|queue|client|msg|cluster)/ ]]; then
                prefix="${BASH_REMATCH[1]}"
            elif [[ $flag =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ && ${COMP_WORDS[i+1]-} == : &&
                    ${COMP_WORDS[i+2]-} =~ ^(topic|group|broker|queue|client|msg|cluster)/ ]]; then
                prefix="$flag:"
            fi
            if [[ -n $prefix ]]; then
                [[ -z $scope || $scope == "$prefix" ]] || return 0
                scope="$prefix"
            fi
            # A cluster target also selects the inventory for other addresses.
            if [[ $flag =~ ^([a-zA-Z0-9_.-]+:)?cluster/(.*)$ ]]; then
                flag="--cluster=${BASH_REMATCH[2]}"
            fi
        fi
        # get prod:client/id --on group/x inherits prod from the client.
        if [[ $verb == get && ${COMP_WORDS[prev]} == --on ]]; then
            if [[ $flag == *:client/* ]]; then
                scope="${flag%%:*}:"
            elif [[ ${COMP_WORDS[i+1]-} == : && ${COMP_WORDS[i+2]-} == client/* ]]; then
                scope="$flag:"
            fi
        fi
        case "$flag" in
            -n|--namesrvAddr|--context|--context-file|--cluster)
                i=$((i+1))
                if [[ ${COMP_WORDS[i]-} == = ]]; then i=$((i+1)); fi
                value="${COMP_WORDS[i]-}"
                ;;
            -n?*) value="${flag#-n}"; value="${value#=}"; flag=-n ;;
            --namesrvAddr=*|--context=*|--context-file=*|--cluster=*)
                value="${flag#*=}"
                flag="${flag%%=*}"
                ;;
            *) continue ;;
        esac
        while [[ ${COMP_WORDS[i+1]-} == : ]]; do
            value+=":${COMP_WORDS[i+2]-}"
            i=$((i+2))
        done
        [[ -n $value ]] || return 0
        if [[ $flag == --cluster ]]; then
            [[ -z $cluster || $cluster == "$value" ]] || return 0
            cluster=$value
        else
            target+=("$flag" "$value")
        fi
    done
    if [[ -n $cluster ]]; then target+=("--cluster=$cluster"); fi
    if [[ -n $scope && $word != "$scope"* ]]; then
        [[ $word == group/* || ( $verb == record && $word != *:* ) ]] || return 0
        lead="$scope"
        word="$scope$word"
    fi
    while IFS= read -r candidate; do
        printf -v escaped '%q' "${candidate#"$lead"}"
        COMPREPLY+=("$escaped")
    done < <(command rocketmq-rs __complete "$word" "${target[@]}" 2>/dev/null)
    return 0
}
"#;

pub(super) fn powershell(script: String, tree: &Command) -> String {
    // PowerShell's static generator skips finite argument values. Derive
    // those from the same tree, without inserting any defaults into the script.
    let mut choices = String::new();
    for command in tree.get_subcommands() {
        let verb = command.get_name();
        for arg in command.get_arguments().filter(|a| !a.is_hide_set()) {
            let values = arg
                .get_possible_values()
                .into_iter()
                .filter(|v| !v.is_hide_set())
                .map(|v| format!("'{}'", v.get_name().replace('\'', "''")))
                .collect::<Vec<_>>();
            if !values.is_empty() {
                let previous = arg.get_long().map_or_else(|| verb.into(), |flag| format!("--{flag}"));
                let _ = writeln!(choices, "        '{verb};{previous}' {{ @({}) }}", values.join(", "));
            }
        }
    }
    let hook = POWERSHELL.replace("        # finite choices", choices.trim_end());
    script
        .replace(
            "-CommandName 'rocketmq-rs'",
            "-CommandName 'rocketmq-rs','rocketmq-rs.exe'",
        )
        .replacen("    $commandElements = $commandAst.CommandElements", &hook, 1)
        .replacen(
            "    $completions.Where{",
            "    $completions.Where{ $_.CompletionText -cnotin $hiddenFlags -and",
            1,
        )
}

const POWERSHELL: &str = r#"    $tokens = $commandAst.CommandElements
    $commandElements = $tokens
    $verb = if ($tokens.Count -gt 1) { $tokens[1].Extent.Text } else { '' }
    # Preserve the forwarded lag subcommand. Other watch positionals are addresses.
    if ($verb -ceq 'watch' -and $tokens.Count -gt 2 -and $tokens[2].Extent.Text -ceq 'lag') { $verb = 'watch lag' }
    # The static generator treats positional values as nested verbs.
    if ($verb -cin 'ls','get','set','lab','undo','refs','why','diff','wait','watch','record','tail','catalog','completion') { $commandElements = $tokens[0,1] }
    # Preserve pack for static flags and keep private recording paths offline.
    if ($verb -ceq 'record' -and $tokens.Count -gt 2 -and
        $tokens[2] -is [StringConstantExpressionAst] -and $tokens[2].Value -ceq 'pack') {
        $verb = 'record pack'
        $commandElements = $tokens[0,1,2]
    }
    $hiddenFlags = @()
    if ($verb -ceq 'set') {
        foreach ($token in $tokens) {
            if ($token.Extent.Text -ceq '--rehearse') { $hiddenFlags += '--apply','--expect','--review','--note' }
            if ($token.Extent.Text -cmatch '^--(apply|expect|review|note)(=|$)') { $hiddenFlags += '--rehearse' }
        }
    }
    if ($verb -cin 'why','record') {
        $message = $false
        for ($i = 2; $i -lt $tokens.Count; $i++) {
            if ($tokens[$i-1].Extent.Text -cin '--at','--context-file','-o','--directory','--group','--topic') { continue }
            if ($tokens[$i] -is [StringConstantExpressionAst] -and $tokens[$i].Value -cmatch '^(?:[A-Za-z0-9_.-]+:)?(broker|cluster|msg)/([^/]*)$') {
                $hiddenFlags += '--topic'
                if ($Matches[1] -ceq 'msg') { $message = $true }
            }
        }
        if (!$message) { $hiddenFlags += '--group' }
    }
    $previous = ''
    foreach ($token in $tokens) {
        # PowerShell may offer only the suffix after a colon in an option value.
        if ($token.Extent.StartOffset -lt $cursorPosition -and $token.Extent.EndOffset -ge $cursorPosition -and
            (($verb -ceq 'record' -and $token.Extent.Text -cmatch '^-o.+') -or
             ($verb -cin 'why','record' -and $token.Extent.Text -cmatch '^--group='))) { return }
        if ($token.Extent.EndOffset -gt ($cursorPosition - $wordToComplete.Length)) { break }
        $previous = if ($token -is [StringConstantExpressionAst]) { $token.Value } else { $token.Extent.Text }
    }
    if (!$wordToComplete.StartsWith('-')) {
        $choices = switch -CaseSensitive ("$verb;$previous") {
        # finite choices
        }
        foreach ($value in $choices) {
            if ($value.StartsWith($wordToComplete, [StringComparison]::Ordinal)) {
                [CompletionResult]::new($value, $value, 'ParameterValue', $value)
            }
        }
    }
    if ($previous -ceq '--on' -and $verb -ceq 'ls' -and $tokens[2].Extent.Text -ceq 'topics') {
        if ('lab:'.StartsWith($wordToComplete, [StringComparison]::Ordinal)) {
            [CompletionResult]::new('lab:', 'lab:', 'ParameterValue', 'Temporary local lab')
        }
        return
    }
    if ($previous -ceq '--on' -and !$wordToComplete) { $wordToComplete = 'group/' }
    $addressPosition = $previous -cnotin '-n','--namesrvAddr','--context','--context-file','--cluster','--where','--output','--max-calls','--topic','--fail-on' -and
        $previous -cnotin '--group','--at','--until','--hold','--timeout','--interval','-o','--directory','--every','--keep','--max-size'
    if ($addressPosition -and $verb -cin 'why','record' -and $wordToComplete -cmatch '^([A-Za-z0-9_.-]+:)?(cl[a-z]*|m[a-z]*)$') {
        foreach ($prefix in 'cluster/','msg/') {
            if (!$prefix.StartsWith($Matches[2], [StringComparison]::Ordinal)) { continue }
            $name = [string]$Matches[1] + $prefix
            [CompletionResult]::new($name, $name, 'ParameterValue', $name)
            return
        }
    }
    if ($addressPosition -and $wordToComplete -cmatch '^(?:[A-Za-z0-9_.-]+:)?(topic|group|broker)/') {
        $kind = $Matches[1]
        if ($previous -ceq '--on') {
            if ($verb -cnotin 'ls','get' -or $kind -cne 'group') { return }
        } elseif ($verb -ceq 'why') {
            if ($kind -cnotin 'group','broker') { return }
        } elseif ($verb -cnotin 'get','wait','watch','record' -and ($verb -cne 'refs' -or $kind -ceq 'broker')) { return }
        # PowerShell 7.7+ accepts a single empty string to suppress filename fallback.
        # Older versions throw on both null and empty strings, so emit no objects there.
        $noMatches = @(if ($PSVersionTable.PSVersion -ge [version]'7.7') { '' })
        # Keep the static choices above, but never query a live inventory
        # for a recording path or an address anywhere on a replay line.
        foreach ($token in $tokens) {
            $option = if ($token -is [StringConstantExpressionAst]) { $token.Value } else { $token.Extent.Text }
            if ($option -cmatch '^--at(?:=|$)') { return $noMatches }
            if ($verb -ceq 'why' -and $option -cmatch '^--group(?:=|$)') { return $noMatches }
            if ($verb -ceq 'why' -and $kind -ceq 'broker' -and $option -cmatch '^--topic(?:=|$)') { return $noMatches }
        }
        $target = @()
        $scope = ''
        $cluster = ''
        for ($i = 2; $i -lt $tokens.Count; $i++) {
            $flag = $tokens[$i].Extent.Text
            if ($verb -ceq 'record') {
                if ($flag -cin '-o','--directory','--every','--keep','--max-size','--max-calls','--group') { $i++; continue }
                if ($tokens[$i] -is [StringConstantExpressionAst] -and
                    $tokens[$i].Value -cmatch '^([A-Za-z0-9][A-Za-z0-9_.-]*:)(topic|group|broker|queue|client|msg|cluster)/') {
                    if ($scope -and $scope -cne $Matches[1]) { return $noMatches }
                    $scope = $Matches[1]
                }
                if ($tokens[$i] -is [StringConstantExpressionAst] -and $tokens[$i].Value -cmatch '^(?:[A-Za-z0-9_.-]+:)?cluster/(.*)$') {
                    $flag = '--cluster=' + $Matches[1]
                }
            }
            if ($previous -ceq '--on' -and $flag -cmatch '^([A-Za-z0-9_.-]+:)client/') {
                $scope = $Matches[1]
            }
            if ($flag -cin '-n','--namesrvAddr','--context','--context-file','--cluster') {
                $i++
                if ($i -ge $tokens.Count -or $tokens[$i] -isnot [StringConstantExpressionAst]) { return $noMatches }
                if ($flag -cne '--cluster') { $target += $flag, $tokens[$i].Value; continue }
                $flag = '--cluster=' + $tokens[$i].Value
            } elseif ($flag -cmatch '^(--(namesrvAddr|context|context-file|cluster)=|-n.)') {
                # -n127.0.0.1:9876 is two adjacent AST nodes.
                while ($i + 1 -lt $tokens.Count -and $tokens[$i+1].Extent.StartOffset -eq $tokens[$i].Extent.EndOffset) {
                    $i++
                    $flag += $tokens[$i].Extent.Text
                }
            } else { continue }
            if ($flag.StartsWith('--cluster=', [StringComparison]::Ordinal)) {
                if ($cluster -and $cluster -cne $flag) { return $noMatches }
                $cluster = $flag
            } else { $target += $flag }
        }
        if ($cluster) { $target += $cluster }
        if ($wordToComplete.StartsWith($scope, [StringComparison]::Ordinal)) {
            $scope = ''
        } elseif ($wordToComplete -cnotmatch '^(topic|group|broker)/') { return $noMatches }
        $wordToComplete = $scope + $wordToComplete
        $candidates = @(& rocketmq-rs __complete $wordToComplete @target 2>$null)
        if ($candidates.Count -eq 0) { return $noMatches }
        foreach ($candidate in $candidates) {
            $name = $candidate.Substring($scope.Length)
            $value = $name
            if ($value -cmatch '[^a-zA-Z0-9_./:%-]') {
                $value = "'" + ($value -replace "(['\u2018-\u201B])", '$1$1') + "'"
            }
            [CompletionResult]::new($value, $name, 'ParameterValue', $name)
        }
        return
    }"#;
