"""Keep Pangrova-owned source files and types named for their domain responsibility."""
import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = {'.java', '.cpp', '.cc', '.cxx', '.c', '.h', '.hpp', '.hh', '.hxx', '.rs', '.py', '.proto'}
GENERIC = re.compile(r'(?:bindings?|wir(?:e)?ings?)(?:(?:integration|property|smoke|unit|e2e|regression)?tests?|fixtures?)?$',
                     re.IGNORECASE)
V2 = 'pangrova-protocol/src/main/proto/pangrova/protocol/v2/'
EXECUTION = V2 + 'execution_binding.proto'
# Published Protobuf file/message identities are public imports, descriptor names
# and (for Any) serialized type URLs. Exempt specific names, never an entire file.
PUBLISHED_MESSAGES = {
    EXECUTION: {'ArtifactBinding', 'ArtifactWriteBinding', 'ModelBinding', 'PolicyBinding',
                'ExchangeInputBinding', 'RuntimeFilterBinding', 'OperatorBinding'},
    V2 + 'task.proto': {'CdcIngestBinding', 'ObjectStoreExecutionBinding', 'LanceWriteBinding',
                        'ConnectorWriteBinding', 'WriteOutputBinding', 'PhysicalFileWriteBinding',
                        'ShuffleExecutionBinding'},
    V2 + 'connector.proto': {'CatalogExecutionBinding'},
    'pangrova-protocol/src/main/proto-imports/substrait/plan.proto': {'DynamicParameterBinding'},
}
# Skip comments and literal contents: an example in documentation or a diagnostic
# naming a third-party type is not a declaration. Preserve line numbers.
NON_CODE = re.compile(
    r'//[^\n]*|/\*.*?\*/|""".*?"""|R"(?P<delimiter>[^\s()\\]{0,16})\(.*?\)(?P=delimiter)"'
    r'|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\\n])*\'', re.DOTALL)
DECLARATION = re.compile(
    r'(?<![\w.])(?:class|interface|record|enum(?:\s+class)?|struct|union|message|trait|type)\s+'
    r'([A-Za-z_]\w*)|\busing\s+([A-Za-z_]\w*)\s*=')
C_TYPEDEF = re.compile(r'\btypedef\s+[^;{}]*?\b([A-Za-z_]\w*)\s*;')


def violations(path, text):
    name = path.as_posix()
    if path.suffix not in SOURCE:
        return
    if GENERIC.search(path.stem) and name != EXECUTION:
        yield f'{path}: generic source filename'
    if not re.search(r'binding|wir(?:e)?ing', text, re.IGNORECASE):
        return
    if path.suffix == '.py':
        for node in ast.walk(ast.parse(text, filename=name)):
            if isinstance(node, ast.ClassDef) and GENERIC.search(node.name):
                yield f'{path}:{node.lineno}: generic type name {node.name}'
        return
    code = NON_CODE.sub(lambda m: '\n' * m[0].count('\n') + ' ', text)
    exempt = PUBLISHED_MESSAGES.get(name, ())
    patterns = [DECLARATION]
    if path.suffix in {'.h', '.cpp', '.cc', '.c', '.cxx', '.hh', '.hpp', '.hxx'}:
        patterns.append(C_TYPEDEF)
    for pattern in patterns:
        for match in pattern.finditer(code):
            identifier = next(g for g in match.groups() if g is not None)
            if GENERIC.search(identifier) and identifier not in exempt:
                line = code.count('\n', 0, match.start()) + 1
                yield f'{path}:{line}: generic type name {identifier}'


def source_paths(root):
    """Check tracked and new source files, including unstaged local renames."""
    paths = subprocess.check_output(
        ['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z'], cwd=root
    ).decode().split('\0')
    return sorted({Path(raw) for raw in paths if raw and Path(raw).suffix in SOURCE
                   and (root / raw).is_file()})


def main():
    problems = []
    for path in source_paths(ROOT):
        problems.extend(violations(path, (ROOT / path).read_text('utf-8')))
    if problems:
        print('\n'.join(problems), file=sys.stderr)
        return 1
    print('OK: Pangrova source filenames and type names describe domain responsibilities.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
