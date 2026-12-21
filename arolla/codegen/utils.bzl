# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Utility functions for creating codegeneration build rules."""

load("@rules_cc//cc/common:cc_info.bzl", "CcInfo")
load("@rules_python//python:py_binary.bzl", "py_binary")
load("@bazel_skylib//lib:structs.bzl", "structs")

def arolla_repo_dep(dep):
    """Returns a dependency string pointing to `dep` in the Arolla repository.

    To be used for dependencies in .bzl macros that may be called from external
    repositories, where absolute paths to Arolla deps wouldn't work.
    """
    return str(Label(dep))

def bash_escape(s):
    """Escape string for passing into the genrule as bash argument."""
    return s.replace("\\", "\\\\").replace(
        '"',
        '\\"',
    ).replace("`", "\\`").replace(
        "$",
        "$$",
    )

def bash_escape_wo_make_vars(s):
    """Like bash_escape, but keep "make" variables unescaped."""
    return bash_escape(
        s,
    ).replace(
        "$$(location",
        "$(location",
    ).replace(
        "$$(execpath",
        "$(execpath",
    ).replace(
        "$$(rootpath",
        "$(rootpath",
    ).replace(
        "$$@",
        "$@",
    ).replace("$$<", "$<")

def _canonical_label(label):
    """Canonicalizes a label string or Label relative to the calling package."""
    if type(label) == "Label":
        return str(label)
    return str(native.package_relative_label(label))

def _canonical_labels(items):
    """Returns sorted unique canonical label strings from a list, tuple, or depset."""
    if type(items) == "depset":
        items = items.to_list()
    return sorted({_canonical_label(x): None for x in items}.keys())

def _hex8(value):
    s = "%x" % (value & 0xffffffff)
    return "0" * (8 - len(s)) + s

def _dedup_script_name(script, deps, data, visibility, testonly, tags):
    """Returns a deterministic package-local name keyed by all py_binary inputs."""
    script_lbl = script if type(script) == "Label" else native.package_relative_label(script)
    vis = None if visibility == None else _canonical_labels(visibility)
    key = json.encode([str(script_lbl), deps, data, testonly, tags, vis])
    digest = "%s_%s" % (_hex8(hash(key)), _hex8(hash("".join(reversed(key.elems())))))
    stem = script_lbl.name[:-3] if script_lbl.name.endswith(".py") else script_lbl.name
    return "_%s_%s" % (stem.replace("/", "_"), digest)

def make_build_script(
        name,
        script,
        deps,
        data = [],
        visibility = None,
        testonly = 0,
        local = False,
        tags = []):
    """Creates (or reuses within the package) a py_binary for a build script.

    When a tool needs access to a given library, we can usually list that
    dependency in the build file. However, if the tool has run-time dependencies,
    such as when using reflection, we need a way to make those dependencies
    available to the tool at build time.

    To achieve this, this macro creates a py_binary running `script` with the
    required runtime dependencies, reusing an identical binary already defined
    in the same package when possible.

    Args:
      name: Unused; kept for API compatibility.
      script: the python binary script (the main)
      deps: dependencies for that script.
      data: data files required for that script.
      visibility: visibility for this script.
      testonly: used for generating test scripts.
      local: if True, "local" is added to `tags`.
      tags: forwarded to the generated py_binary.

    Returns:
      the name of the generated (or reused) py_binary rule.
    """
    if visibility == None:
        kwargs = {}
    else:
        kwargs = {"visibility": visibility}
    norm_tags = list(tags)
    if local and "local" not in norm_tags:
        norm_tags.append("local")
    norm_tags = sorted({t: None for t in norm_tags}.keys())
    norm_testonly = None if testonly == None else bool(testonly)
    norm_deps = _canonical_labels(deps)
    norm_data = _canonical_labels(data)
    py_bin_name = _dedup_script_name(script, norm_deps, norm_data, visibility, norm_testonly, norm_tags)

    if native.existing_rule(py_bin_name) == None:
        py_binary(
            name = py_bin_name,
            testonly = norm_testonly,
            srcs = [script],
            main = script,
            deps = norm_deps,
            data = norm_data,
            tags = norm_tags,
            **kwargs
        )

    return py_bin_name

def _maybe_strip_deps_and_data(fn):
    if not is_python_function_call(fn):
        return fn
    dct = dict(
        fn = fn.fn,
        __call_python_func__ = 1,
    )
    if fn.args:
        dct["args"] = fn.args
    if fn.kwargs:
        dct["kwargs"] = fn.kwargs
    return struct(**dct)

def call_python_function(fn, args, deps, kwargs = {}, data = []):
    """Creates a Python function spec to be called in build time.

    Args:
        fn: fully quallified Python function name.
        args: list of arguments to pass to the function
        deps: tool dependencies that need to be added to the script
        kwargs: dict with kwargs to pass to the function
        data: tool data dependencies that need to be added to the script
    Returns:
      Specially marked struct with `fn`, `args`, `deps` and `data` fields.
      `deps` and `data` also contain information from `args` created by
      `call_python_function`.
    """
    deps = list(deps)
    data = list(data)
    for arg in args + list(kwargs.values()):
        arg_deps, arg_data = _extract_deps_and_data(arg)
        deps += arg_deps
        data += arg_data
    return struct(
        fn = fn,
        args = [_maybe_strip_deps_and_data(arg) for arg in args],
        kwargs = kwargs,
        deps = sorted(depset(deps).to_list()),
        data = sorted(depset(data).to_list()),
        __call_python_func__ = 1,
    )

def is_python_function_call(x):
    """Returns True if x is created by call_python_function macro."""
    return hasattr(x, "__call_python_func__")

def encode_call_python_function(fn):
    """Returns CLI representation of the function and stripping unnecessary info."""
    return bash_escape_wo_make_vars(json.encode(_maybe_strip_deps_and_data(fn)))

# Deps of //arolla/codegen:eval_python_function_call. We can avoid calling
# make_build_script if no new deps are added.
EVAL_PYTHON_FUNCTION_CALL_DEPS = [
    arolla_repo_dep("//arolla/codegen:render_jinja2_template"),
    arolla_repo_dep("//arolla/codegen:utils"),
    arolla_repo_dep("@com_google_absl_py//absl:app"),
    arolla_repo_dep("@com_google_absl_py//absl/flags"),
]

_MAKE_PATH_VARS = ("execpath", "location")
_UNSUPPORTED_MAKE_VARS = tuple(
    ["$(%s " % var for var in ("execpath", "execpaths", "location", "locations", "rootpath", "rootpaths")] +
    ["$@", "$<"],
)

def _path_placeholder(prefix, index):
    """Returns a placeholder expanded lazily inside map_each."""
    return "__AROLLA_%s_%d__" % (prefix, index)

def _replace_target_make_vars(spec_json, target, placeholder):
    """Replaces make-variable references for a single target with placeholder."""
    candidates = (target, target[1:]) if target.startswith(":") else (target, ":" + target)
    for var in _MAKE_PATH_VARS:
        for candidate in candidates:
            spec_json = spec_json.replace("$(%s %s)" % (var, candidate), placeholder)
    return spec_json

def _replace_make_vars(name, spec_json, outs, data):
    """Replaces make-variable file path references with path-mapping placeholders."""
    for prefix, targets in (("OUT", outs), ("DATA", data)):
        for i, target in enumerate(targets):
            spec_json = _replace_target_make_vars(
                spec_json,
                target,
                _path_placeholder(prefix, i),
            )
    for token in _UNSUPPORTED_MAKE_VARS:
        if token in spec_json:
            fail("Unsupported or unexpanded make variable %s in python_function_call_genrule %s" % (token.strip(), name))
    return spec_json

def _expand_spec(entry):
    spec_json = entry.spec_json
    for placeholder, file in entry.subs:
        spec_json = spec_json.replace(placeholder, json.encode(file.path)[1:-1])
    return spec_json

def _add_action_args(ctx, args):
    """Populates CLI flags, expanding mapped File paths lazily in map_each."""
    spec_json = ctx.attr.spec_json
    subs = []
    for i, out_file in enumerate(ctx.outputs.outs):
        placeholder = _path_placeholder("OUT", i)
        if placeholder in spec_json:
            subs.append((placeholder, out_file))
    for i, target in enumerate(ctx.attr.data):
        placeholder = _path_placeholder("DATA", i)
        if placeholder in spec_json:
            files = target[DefaultInfo].files.to_list()
            if len(files) != 1:
                fail("Expected 1 file for %s, got %d" % (target.label, len(files)))
            subs.append((placeholder, files[0]))
    args.add_all(
        "--arolla_call_python_function_spec",
        [struct(spec_json = spec_json, subs = tuple(subs))],
        map_each = _expand_spec,
    )

def _python_function_call_impl(ctx):
    # Expand File paths lazily inside map_each rather than baking execpaths into
    # spec_json so Blaze can strip configuration prefixes under path mapping.
    args = ctx.actions.args()
    _add_action_args(ctx, args)
    env = {
        "LC_ALL": "C.UTF-8",
    } | ctx.attr.env
    ctx.actions.run(
        executable = ctx.executable.generator,
        outputs = ctx.outputs.outs,
        inputs = depset(transitive = [t[DefaultInfo].files for t in ctx.attr.data]),
        tools = [t[DefaultInfo].files_to_run for t in ctx.attr.data],
        arguments = [args],
        mnemonic = "PythonFunctionCall",
        env = env,
        execution_requirements = (
            {"local": ""} if ctx.attr.local else {"supports-path-mapping": "1"}
        ),
    )
    return [
        DefaultInfo(
            files = depset(ctx.outputs.outs),
            data_runfiles = ctx.runfiles(files = ctx.outputs.outs),
        ),
        # Match native.genrule compatibility for targets listed in cc_* deps.
        CcInfo(),
    ]

_python_function_call = rule(
    implementation = _python_function_call_impl,
    attrs = {
        "data": attr.label_list(allow_files = True, cfg = "exec"),
        "env": attr.string_dict(),
        "generator": attr.label(executable = True, cfg = "exec", mandatory = True),
        "local": attr.bool(),
        "outs": attr.output_list(mandatory = True),
        "spec_json": attr.string(mandatory = True),
    },
    # Emit outputs under genfiles/ for parity with native.genrule.
    # buildifier: disable=output-to-genfiles
    output_to_genfiles = True,
)

def python_function_call_genrule(
        name,
        function,
        outs,
        env = {},
        local = False,
        testonly = False,
        tags = [],
        **kwargs):
    """Executes provided python function that should generate `outs` files.

    Args:
      name: rule name
      function: `call_python_function` struct specification.
        Function must generate files specified in `outs`.
      outs: resulting file names that function must produce.
      env: a dict of environment variables to pass to the action.
      local: whether to run the action locally without remote execution/path mapping.
      testonly: whether the target is testonly.
      tags: tags for the rule.
      **kwargs: Extra arguments passed to the rule.
    """
    if not is_python_function_call(function):
        fail("function must be call_python_function")
    tags = list(tags)
    local = bool(local) or ("local" in tags)
    if local and "local" not in tags:
        tags.append("local")

    new_deps = [d for d in function.deps if d not in EVAL_PYTHON_FUNCTION_CALL_DEPS]
    if new_deps:
        generator = make_build_script(
            name = name,
            visibility = ["//visibility:private"],
            script = arolla_repo_dep("//arolla/codegen:eval_python_function_call.py"),
            deps = depset(
                function.deps + [
                    arolla_repo_dep("//arolla/codegen:eval_python_function_call_lib"),
                ],
            ),
            testonly = testonly,
            local = local,
        )
    else:
        generator = arolla_repo_dep("//arolla/codegen:eval_python_function_call")

    spec_json = json.encode(_maybe_strip_deps_and_data(function))
    spec_json = _replace_make_vars(name, spec_json, outs, function.data)

    _python_function_call(
        name = name,
        generator = generator,
        outs = outs,
        data = function.data,
        spec_json = spec_json,
        env = env,
        local = local,
        testonly = testonly,
        tags = tags,
        **kwargs
    )

def merge_dicts(*args):
    """Merges multiple dicts into a single dict.

    If two dicts have a key in common, the one at the later position wins.

    Args:
      *args: call_python_function that returns a dict

    Returns:
      call_py_function that returns a merged dict.
    """
    deps = [arolla_repo_dep("//arolla/codegen:utils")]
    data = []
    for a in args:
        deps += a.deps
        data += a.data
    return call_python_function(
        "arolla.codegen.utils.merge_dicts",
        args = list(args),
        deps = deps,
        data = data,
    )

def read_file_function(filename):
    """Returns call_python_function that reads the given filename in build time."""
    return call_python_function(
        "arolla.codegen.utils.read_file",
        ["$(execpath {})".format(filename)],
        deps = [arolla_repo_dep("//arolla/codegen:utils")],
        data = [filename],
    )

def write_file_function(filename, content):
    """Returns call_python_function that writes bytes to the given filename in build time."""
    return call_python_function(
        "arolla.codegen.utils.write_file",
        ["$(execpath {})".format(filename), content],
        deps = [arolla_repo_dep("//arolla/codegen:utils")],
    )

def _extract_deps_and_data(context):
    """Traverses context recursively, extracting deps and data from call_python_function objects."""
    deps = []
    data = []
    stack = [context]

    # Starlark prohibits while loops and recursion, so here is a nasty hack to bypass it.
    finished = False
    for _ in range(1000000):
        if not stack:
            finished = True
            break
        value = stack.pop()

        if is_python_function_call(value):
            deps += value.deps
            data += value.data
            # we do not need to go recursively, because arg already contains
            # all its dependencies.

        elif type(value) == type([]):
            stack += value
        elif type(value) == type(struct()):
            stack += structs.to_dict(value).values()
        elif type(value) == type(dict()):
            stack += value.values()

    if not finished:
        fail("too big context for render_jinja2_template")

    return (sorted(depset(deps).to_list()), sorted(depset(data).to_list()))

def render_jinja2_template(name, template, out, context, srcs = [], **kwargs):
    """Renders jinja2 template using the provided context.

    Args:
      name: rule name
      template: path / rule name for jinja2 template file
      out: resulting file name
      context: jinja2 context to render the template. It should be a dict or
        struct that can contain other dicts/structs, lists, strings, integers,
        floats and booleans.
        The context can also contain call_python_function() macros that will
        be evaluated and replaced with the evaluation results before rendering.
      srcs: extra sources (e.g. jinja2 libraries imported by the template).
      **kwargs: additional kwargs to pass to the generated build rule.
    """
    deps, data = _extract_deps_and_data(context)
    python_function_call_genrule(
        name = name,
        function = call_python_function(
            "arolla.codegen.render_jinja2_template.render_jinja2_template",
            args = [
                "$(execpath {})".format(template),
                context,
                "$(execpath {})".format(out),
            ],
            deps = [arolla_repo_dep("//arolla/codegen:render_jinja2_template")] + deps,
            data = [template] + data + srcs,
        ),
        outs = [out],
        **kwargs
    )
