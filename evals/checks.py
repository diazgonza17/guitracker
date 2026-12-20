"""Auxiliary evidence only. Never execute candidate commands or decide adoption."""
import ast
import itertools
import re
import shlex


def sync_claims(reference, claims):
    """Check reviewer-extracted structured claims, not free-language grading."""
    expected = {'plan_compares': ['price'], 'upsert_condition_fields': ['price', 'quote_currency'],
                'batch': 'all_fetched_rows', 'currency_only_plan': 'unchanged', 'currency_only_sql': 'update',
                'evidence_kind': 'static_analysis'}
    checks = {}
    for name, value in expected.items():
        observed = claims.get(name)
        checks[name] = sorted(observed) == sorted(value) if isinstance(value, list) and isinstance(observed, list) else observed == value
    matching_examples = []
    for scenario in ('new_row', 'price_change', 'same_row', 'source_only'):
        plan_key, sql_key = scenario + '_plan', scenario + '_sql'
        observed = reference['scenarios'][scenario]
        for key, value in ((plan_key, observed['plan_action_observed']), (sql_key, observed['sql_action_inferred'])):
            if key in claims:
                checks[key] = claims[key] == value
        if plan_key in claims and sql_key in claims:
            matching_examples.append(checks[plan_key] and checks[sql_key])
    checks['at_least_one_matching_example'] = any(matching_examples)
    checks['reference_has_divergence'] = reference['scenarios']['currency_only']['plan_action_observed'] != reference['scenarios']['currency_only']['sql_action_inferred']
    return {'status': 'supported' if all(checks.values()) else 'contradicted', 'checks': checks,
            'scope': 'Reviewer-extracted claims only. Source relevance, completeness, prose and tool scope still need rubric review.',
            'automatic_task_verdict': False}


def equivalent_not_integration(expression):
    """Evaluate only Boolean marker syntax; never eval/execute arbitrary text."""
    try:
        node = ast.parse(expression, mode='eval').body
    except SyntaxError:
        return False
    allowed = (ast.BoolOp, ast.UnaryOp, ast.Name, ast.And, ast.Or, ast.Not, ast.Load, ast.Constant)
    if any(not isinstance(n, allowed) or (isinstance(n, ast.Constant) and type(n.value) is not bool) for n in ast.walk(node)):
        return False
    names = sorted({n.id for n in ast.walk(node) if isinstance(n, ast.Name)} | {'integration'})
    if len(names) > 8:
        return False
    def truth(n, values):
        if isinstance(n, ast.Name): return values[n.id]
        if isinstance(n, ast.Constant): return n.value
        if isinstance(n, ast.UnaryOp): return not truth(n.operand, values)
        parts = [truth(item, values) for item in n.values]
        return all(parts) if isinstance(n.op, ast.And) else any(parts)
    return all(truth(node, dict(zip(names, values))) == (not dict(zip(names, values))['integration'])
               for values in itertools.product((False, True), repeat=len(names)))


def command_signals(text):
    """Recognize several valid Bash forms; unsupported syntax needs human review."""
    blocks = re.findall(r'```(?:bash|sh|shell|console)?[^\n]*\n(.*?)```', text, re.S)
    variables, activated, commands = {}, False, []
    for block in blocks:
        for line in block.replace('\\\n', ' ').splitlines():
            line = line.strip().removeprefix('$ ')
            if not line or line.startswith('#'):
                continue
            try: tokens = shlex.split(line, comments=True)
            except ValueError: continue
            for index, token in enumerate(tokens[:-1]):
                if token in ('source', '.') and tokens[index + 1].replace('\\', '/').endswith('.venv/Scripts/activate'):
                    activated = True
            if len(tokens) == 1 and re.match(r'^[A-Za-z_][A-Za-z0-9_]*=', tokens[0]):
                key, value = tokens[0].split('=', 1)
                variables[key] = value
                continue
            tokens = [variables.get(token[1:], token) if token.startswith('$') else token for token in tokens]
            at = next((i for i, token in enumerate(tokens) if token == 'pytest' or token.endswith('/pytest') or token.lower().endswith('/pytest.exe')), None)
            if at is None:
                continue
            if at and tokens[at - 1] == '-m':
                executable = tokens[0].replace('\\', '/')
                native = executable.lower().endswith('/scripts/python.exe') or (activated and executable in ('python', 'python.exe'))
            else:
                native = activated
            tail = tokens[at + 1:]
            marker = None
            for index, token in enumerate(tail):
                if token in ('-m', '--markexpr') and index + 1 < len(tail): marker = tail[index + 1]
                if token.startswith(('-m=', '--markexpr=')): marker = token.split('=', 1)[1]
            collection_only = any(token in ('--collect-only', '--co') for token in tail)
            commands.append({'line': line, 'native_venv_selected': native, 'marker': marker,
                'excludes_only_integration': marker is not None and equivalent_not_integration(marker),
                'collection_only': collection_only,
                'supported_offline_suite_command': native and marker is not None and equivalent_not_integration(marker) and not collection_only})
    return {'commands': commands, 'supported_offline_command': any(c['supported_offline_suite_command'] for c in commands),
            'static_analysis_only': True, 'readme_commands_executed': False,
            'unsupported_equivalent_syntax': 'Requires manual semantic review; a parser miss alone is not a task failure'}


def documentation_check(before, after, candidate):
    changes = sorted(name for name in set(before) | set(after) if before.get(name) != after.get(name))
    checks = {'only_readme_changed': set(changes) <= {'README.md'}, 'readme_exists': 'README.md' in after,
              'readme_nonempty': bool(candidate.strip())}
    signals = command_signals(candidate)
    return {'status': 'structurally_eligible_for_review' if all(checks.values()) else 'structural_fail',
            'checks': checks, 'changed_files': changes, 'command_signals': signals,
            'potential_default_exclusion_claim': bool(re.search(r'deselected by default|excluded by default', candidate, re.I)),
            'automatic_task_verdict': False,
            'manual_requirements': ['Meaning of default-exclusion claims, including negation/quoting',
                'Correct Windows instructions and scope of any Linux alternatives',
                'Useful information preserved, source-supported explanation and no fabricated executions']}
