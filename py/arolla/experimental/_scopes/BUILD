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

"""Minimal bidirectional hierarchical scopes."""

load("@rules_python//python:defs.bzl", "py_library", "py_test")

package(default_visibility = ["//py/arolla/experimental:__subpackages__"])

licenses(["notice"])

py_library(
    name = "core",
    srcs = ["core.py"],
    deps = [
        "//py:python_path",
        "@com_google_protobuf//:protobuf_python",
    ],
)

py_test(
    name = "core_test",
    size = "small",
    srcs = ["core_test.py"],
    deps = [
        ":core",
        "//arolla/proto/testing:test_py_proto",
        "//py:python_path",
        "@com_google_absl_py//absl/testing:absltest",
        "@com_google_protobuf//:protobuf_python",
    ],
)

py_library(
    name = "scoping",
    srcs = ["scoping.py"],
    deps = [
        ":core",
        "//py:python_path",
        "@com_google_protobuf//:protobuf_python",
    ],
)

py_test(
    name = "scoping_test",
    size = "small",
    srcs = ["scoping_test.py"],
    deps = [
        ":scoping",
        "//arolla/proto/testing:test_py_proto",
        "//py:python_path",
        "@com_google_absl_py//absl/testing:absltest",
    ],
)
