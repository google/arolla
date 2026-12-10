// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#include "py/arolla/abc/py_bind.h"

#include <Python.h>

#include <cstddef>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "absl/base/nullability.h"
#include "absl/container/flat_hash_map.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/expr_attributes.h"
#include "arolla/expr/expr_node.h"
#include "arolla/expr/expr_operator.h"
#include "arolla/expr/expr_operator_signature.h"
#include "arolla/expr/registered_expr_operator.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_value.h"
#include "py/arolla/abc/py_aux_binding_policy.h"
#include "py/arolla/abc/py_expr.h"
#include "py/arolla/abc/py_operator.h"
#include "py/arolla/abc/py_qvalue.h"
#include "py/arolla/abc/py_qvalue_specialization.h"
#include "py/arolla/abc/py_signature.h"
#include "py/arolla/py_utils/py_utils.h"

namespace arolla::python {
namespace {

using ::arolla::expr::BindOp;
using ::arolla::expr::ExprAttributes;
using ::arolla::expr::ExprNode;
using ::arolla::expr::ExprNodePtr;
using ::arolla::expr::ExprOperatorPtr;
using ::arolla::expr::ExprOperatorSignature;
using ::arolla::expr::ExprOperatorSignaturePtr;
using ::arolla::expr::Literal;
using ::arolla::expr::MakeOpNode;
using ::arolla::expr::RegisteredOperator;

// def make_operator_node(
//     op: str|QValue, inputs: tuple[QValue|Expr, ...] = (), /
// ) -> Expr
PyObject* PyMakeOperatorNode(PyObject* /*self*/, PyObject* const* py_args,
                             Py_ssize_t nargs) {
  DCheckPyGIL();
  PyCancellationScope cancellation_scope_guard;
  if (nargs < 1) {
    PyErr_SetString(PyExc_TypeError,
                    "arolla.abc.make_operator_node() missing 1 required "
                    "positional argument: 'op'");
    return nullptr;
  } else if (nargs > 2) {
    return PyErr_Format(PyExc_TypeError,
                        "arolla.abc.make_operator_node() takes 2 positional "
                        "arguments but %zu were given",
                        nargs);
  }
  // Parse `op`.
  auto op = ParseArgPyOperator("arolla.abc.make_operator_node", py_args[0]);
  if (op == nullptr) {
    return nullptr;
  }
  // Parse `inputs`.
  std::vector<ExprNodePtr> inputs;
  if (nargs == 2) {
    PyObject* py_tuple_inputs = py_args[1];
    absl::Span<PyObject*> py_inputs;
    if (!PyTuple_AsSpan(py_tuple_inputs, &py_inputs)) {
      return PyErr_Format(PyExc_TypeError,
                          "arolla.abc.make_operator_node() expected a "
                          "tuple[Expr|QValue, ...], got inputs: %s",
                          Py_TYPE(py_tuple_inputs)->tp_name);
    }
    inputs.resize(py_inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
      if (IsPyExprInstance(py_inputs[i])) {
        inputs[i] = UnsafeUnwrapPyExpr(py_inputs[i]);
      } else if (IsPyQValueInstance(py_inputs[i])) {
        inputs[i] = Literal(UnsafeUnwrapPyQValue(py_inputs[i]));
      } else {
        return PyErr_Format(PyExc_TypeError,
                            "arolla.abc.make_operator_node() expected "
                            "Expr|QValue, got inputs[%zu]: %s",
                            i, Py_TYPE(py_inputs[i])->tp_name);
      }
    }
  }
  ASSIGN_OR_RETURN(auto result, MakeOpNode(std::move(op), std::move(inputs)),
                   SetPyErrFromStatus(_));
  return WrapAsPyExpr(std::move(result));
}

// def unsafe_make_operator_node(
//     op: str|QValue, inputs: tuple[QValue|Expr, ...] = (), /
// ) -> Expr
PyObject* PyUnsafeMakeOperatorNode(PyObject* /*self*/, PyObject* const* py_args,
                                   Py_ssize_t nargs) {
  DCheckPyGIL();
  PyCancellationScope cancellation_scope_guard;
  if (nargs < 1) {
    PyErr_SetString(PyExc_TypeError,
                    "arolla.abc.unsafe_make_operator_node() missing 1 required "
                    "positional argument: 'op'");
    return nullptr;
  } else if (nargs > 2) {
    return PyErr_Format(
        PyExc_TypeError,
        "arolla.abc.unsafe_make_operator_node() takes 2 positional "
        "arguments but %zu were given",
        nargs);
  }
  // Parse `op`.
  ExprOperatorPtr op;
  auto* py_op = py_args[0];
  if (IsPyQValueInstance(py_op)) {
    auto& qvalue_op = UnsafeUnwrapPyQValue(py_op);
    if (qvalue_op.GetType() != GetQType<ExprOperatorPtr>()) {
      PyErr_Format(PyExc_TypeError,
                   "arolla.abc.unsafe_make_operator_node() expected "
                   "Operator|str, got op: %s",
                   Py_TYPE(py_op)->tp_name);
      return nullptr;
    }
    op = qvalue_op.UnsafeAs<ExprOperatorPtr>();
  } else {
    Py_ssize_t op_name_size = 0;
    const char* op_name_data = PyUnicode_AsUTF8AndSize(py_op, &op_name_size);
    if (op_name_data == nullptr) {
      PyErr_Clear();
      PyErr_Format(PyExc_TypeError,
                   "arolla.abc.unsafe_make_operator_node() expected "
                   "Operator|str, got op: %s",
                   Py_TYPE(py_op)->tp_name);
      return nullptr;
    }
    op =
        RegisteredOperator::Make(absl::string_view(op_name_data, op_name_size));
  }
  // Parse `inputs`.
  std::vector<ExprNodePtr> inputs;
  if (nargs == 2) {
    auto* py_tuple_inputs = py_args[1];
    absl::Span<PyObject*> py_inputs;
    if (!PyTuple_AsSpan(py_tuple_inputs, &py_inputs)) {
      return PyErr_Format(PyExc_TypeError,
                          "arolla.abc.unsafe_make_operator_node() expected a "
                          "tuple[Expr|QValue, ...], got inputs: %s",
                          Py_TYPE(py_tuple_inputs)->tp_name);
    }
    inputs.resize(py_inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
      if (IsPyExprInstance(py_inputs[i])) {
        inputs[i] = UnsafeUnwrapPyExpr(py_inputs[i]);
      } else if (IsPyQValueInstance(py_inputs[i])) {
        inputs[i] = Literal(UnsafeUnwrapPyQValue(py_inputs[i]));
      } else {
        return PyErr_Format(PyExc_TypeError,
                            "arolla.abc.unsafe_make_operator_node() expected "
                            "Expr|QValue, got inputs[%zu]: %s",
                            i, Py_TYPE(py_inputs[i])->tp_name);
      }
    }
  }
  return WrapAsPyExpr(ExprNode::UnsafeMakeOperatorNode(
      std::move(op), std::move(inputs), ExprAttributes{}));
}

// def bind_op(
//     op: str|QValue, /, *args: QValue|Expr, **kwargs: QValue|Expr
// ) -> Expr
PyObject* PyBindOp(PyObject* /*self*/, PyObject* const* py_args,
                   Py_ssize_t nargs, PyObject* py_tuple_kwnames) {
  DCheckPyGIL();
  PyCancellationScope cancellation_scope_guard;
  if (nargs == 0) {
    PyErr_SetString(
        PyExc_TypeError,
        "arolla.abc.bind_op() missing 1 required positional argument: 'op'");
    return nullptr;
  }
  // Parse the operator.
  auto op = ParseArgPyOperator("arolla.abc.bind_op", py_args[0]);
  if (op == nullptr) {
    return nullptr;
  }
  // Parse args.
  const auto extract_expr = [](PyObject* py_arg) -> ExprNodePtr /*nullable*/ {
    if (IsPyExprInstance(py_arg)) {
      return UnsafeUnwrapPyExpr(py_arg);
    } else if (IsPyQValueInstance(py_arg)) {
      return Literal(UnsafeUnwrapPyQValue(py_arg));
    } else {
      return nullptr;
    }
  };
  std::vector<ExprNodePtr> args(nargs - 1);
  for (size_t i = 0; i < args.size(); ++i) {
    if (ExprNodePtr expr = extract_expr(py_args[1 + i]); expr == nullptr) {
      return PyErr_Format(
          PyExc_TypeError,
          "arolla.abc.bind_op() expected Expr|QValue, got args[%zu]: %s", i,
          Py_TYPE(py_args[1 + i])->tp_name);
    } else {
      args[i] = std::move(expr);
    }
  }
  // Parse kwargs.
  absl::flat_hash_map<std::string, ExprNodePtr> kwargs;
  absl::Span<PyObject*> py_kwnames;
  PyTuple_AsSpan(py_tuple_kwnames, &py_kwnames);
  kwargs.reserve(py_kwnames.size());
  for (size_t i = 0; i < py_kwnames.size(); ++i) {
    PyObject* const py_key = py_kwnames[i];
    PyObject* const py_arg = py_args[nargs + i];
    Py_ssize_t key_size = 0;
    const char* key_data = PyUnicode_AsUTF8AndSize(py_key, &key_size);
    if (key_data == nullptr) {
      return nullptr;
    }
    absl::string_view key(key_data, key_size);
    if (ExprNodePtr expr = extract_expr(py_arg); expr == nullptr) {
      PyErr_Format(
          PyExc_TypeError,
          "arolla.abc.bind_op() expected Expr|QValue, got kwargs[%R]: %s",
          py_key, Py_TYPE(py_arg)->tp_name);
      return nullptr;
    } else {
      kwargs[key] = std::move(expr);
    }
  }
  // Bind
  ASSIGN_OR_RETURN(auto result, BindOp(std::move(op), args, kwargs),
                   SetPyErrFromStatus(_));
  return WrapAsPyExpr(std::move(result));
}

// def aux_bind_op(
//     op: str|QValue, /, *args: QValue|Expr, **kwargs: QValue|Expr
// ) -> QValue
PyObject* PyAuxBindOp(PyObject* /*self*/, PyObject* const* py_args,
                      Py_ssize_t nargs, PyObject* py_tuple_kwnames) {
  DCheckPyGIL();
  PyCancellationScope cancellation_scope_guard;
  if (nargs == 0) {
    PyErr_SetString(PyExc_TypeError,
                    "arolla.abc.aux_bind_op() missing 1 required positional "
                    "argument: 'op'");
    return nullptr;
  }
  // Parse the operator.
  auto op = ParseArgPyOperator("arolla.abc.aux_bind_op", py_args[0]);
  if (op == nullptr) {
    return nullptr;
  }
  // Bind the arguments.
  ASSIGN_OR_RETURN(auto signature, op->GetSignature(), SetPyErrFromStatus(_));
  std::vector<QValueOrExpr> bound_args;
  AuxBindingPolicyPtr policy_implementation;
  if (!AuxBindArguments(*signature, const_cast<PyObject**>(py_args + 1),
                        nargs - 1, py_tuple_kwnames, &bound_args,
                        &policy_implementation)) {
    return nullptr;
  }
  std::vector<ExprNodePtr> node_deps(bound_args.size());
  for (size_t i = 0; i < bound_args.size(); ++i) {
    node_deps[i] = std::visit(
        [&](auto&& bound_arg) {
          using T = std::decay_t<decltype(bound_arg)>;
          if constexpr (std::is_same_v<T, TypedValue>) {
            auto expr = policy_implementation->MakeLiteral(
                std::forward<decltype(bound_arg)>(bound_arg));
            if (expr == nullptr) {
              // Note: Consider adding a note with the argument name to
              // the error.

              // Forward ValueError, and KeyboardInterrupt to the caller
              // unchanged, and treat any other exceptions as a failure of
              // the binding policy. (See note in
              // AuxBindingPolicy.make_literal()).
              if (!PyErr_ExceptionMatches(PyExc_ValueError) &&
                  !PyErr_ExceptionMatches(PyExc_KeyboardInterrupt)) {
                PyErr_FormatFromCause(
                    PyExc_RuntimeError,
                    "arolla.abc.aux_bind_op() call to make_literal() failed");
              }
            }
            return expr;
          } else {
            return std::forward<decltype(bound_arg)>(bound_arg);
          }
        },
        std::move(bound_args[i]));
    if (node_deps[i] == nullptr) {
      return nullptr;
    }
  }
  // Create an operator node.
  ASSIGN_OR_RETURN(auto result, MakeOpNode(std::move(op), std::move(node_deps)),
                   SetPyErrFromStatus(_));
  return WrapAsPyExpr(std::move(result));
}

// def aux_bind_arguments(
//     op_or_signature: Signature|Operator|str, /,
//     *args: QValue|Expr, **kwargs: QValue|Expr
// ) -> tuple[QValue|Expr, ...]
PyObject* PyAuxBindArguments(PyObject* /*self*/, PyObject* const* py_args,
                             Py_ssize_t nargs, PyObject* py_tuple_kwnames) {
  DCheckPyGIL();
  PyCancellationScope cancellation_scope_guard;
  // The argument binding logic, when signature is already parsed.
  const auto aux_bind_arguments =
      [&](const ExprOperatorSignature& signature) -> PyObject* absl_nullable {
    std::vector<QValueOrExpr> bound_args;
    AuxBindingPolicyPtr policy_implementation;
    if (!AuxBindArguments(signature, const_cast<PyObject**>(py_args + 1),
                          nargs - 1, py_tuple_kwnames, &bound_args,
                          &policy_implementation)) {
      return nullptr;
    }
    auto py_tuple_result = PyObjectPtr::Own(PyTuple_New(bound_args.size()));
    if (py_tuple_result == nullptr) {
      return nullptr;
    }
    for (size_t i = 0; i < bound_args.size(); ++i) {
      PyTuple_SET_ITEM(
          py_tuple_result.get(), i,
          std::visit(
              [](auto&& bound_arg) {
                using T = std::decay_t<decltype(bound_arg)>;
                if constexpr (std::is_same_v<T, TypedValue>) {
                  return WrapAsPyQValue(
                      std::forward<decltype(bound_arg)>(bound_arg));
                } else {
                  return WrapAsPyExpr(
                      std::forward<decltype(bound_arg)>(bound_arg));
                }
              },
              std::move(bound_args[i])));
      if (PyTuple_GET_ITEM(py_tuple_result.get(), i) == nullptr) {
        return nullptr;
      }
    }
    return py_tuple_result.release();
  };
  // Parse the signature.
  if (nargs == 0) {
    PyErr_SetString(PyExc_TypeError,
                    "arolla.abc.aux_bind_arguments() missing 1 required "
                    "positional argument: 'op_or_signature'");
    return nullptr;
  }
  if (PyTuple_Check(py_args[0])) {
    ExprOperatorSignature signature;
    if (!UnwrapPySignature(py_args[0], &signature)) {
      return PyErr_FormatFromCause(
          PyExc_ValueError,
          "arolla.abc.aux_bind_arguments() got invalid signature");
    }
    return aux_bind_arguments(signature);
  } else if (IsPyQValueInstance(py_args[0]) || PyUnicode_Check(py_args[0])) {
    auto op = ParseArgPyOperator("arolla.abc.aux_bind_arguments", py_args[0]);
    if (op == nullptr) {
      return nullptr;
    }
    ASSIGN_OR_RETURN(auto signature, op->GetSignature(), SetPyErrFromStatus(_));
    return aux_bind_arguments(*signature);
  }
  return PyErr_Format(PyExc_TypeError,
                      "arolla.abc.aux_bind_arguments() expected "
                      "Signature|Operator|str, got op_or_signature: %s",
                      Py_TYPE(py_args[0])->tp_name);
}

// def aux_get_python_signature(
//     op: str|QValue, /
// ) -> PySignature|inspect.Signature
PyObject* PyAuxGetPythonSignature(PyObject* /*self*/, PyObject* py_op) {
  DCheckPyGIL();
  auto op = ParseArgPyOperator("arolla.abc.aux_get_python_signature", py_op);
  if (op == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto signature, op->GetSignature(), SetPyErrFromStatus(_));
  return AuxMakePythonSignature(*signature);
}

// A descriptor for `Operator.__call__`.
//
// It is a method descriptor (Py_TPFLAGS_METHOD_DESCRIPTOR), so CPython calls
// it for `op(*args, **kwargs)` with `op` prepended to the arguments, without
// creating a bound method. The call is equivalent to
// `aux_bind_op(op, *args, **kwargs)`.
//
// Accessing `op.__call__` returns `proxy_factory(op)`.
struct PyOperatorCallDescriptorObject final {
  PyObject_HEAD;
  vectorcallfunc vectorcall;
  PyObject* absl_nonnull py_proxy_factory;
};

PyObject* absl_nullable PyOperatorCallDescriptor_vectorcall(
    PyObject* /*self*/, PyObject* const* py_args, size_t nargsf,
    PyObject* py_tuple_kwnames) {
  return PyAuxBindOp(nullptr, py_args, PyVectorcall_NARGS(nargsf),
                     py_tuple_kwnames);
}

PyObject* absl_nullable PyOperatorCallDescriptor_descr_get(
    PyObject* self, PyObject* py_op, PyObject* /*py_type*/) {
  if (py_op == nullptr) {
    return Py_NewRef(self);
  }
  auto* descriptor = reinterpret_cast<PyOperatorCallDescriptorObject*>(self);
  return PyObject_CallOneArg(descriptor->py_proxy_factory, py_op);
}

void PyOperatorCallDescriptor_dealloc(PyObject* self) {
  auto* descriptor = reinterpret_cast<PyOperatorCallDescriptorObject*>(self);
  Py_DECREF(descriptor->py_proxy_factory);
  PyObject_Free(self);
}

PyTypeObject PyOperatorCallDescriptor_Type = {
    .ob_base = {PyObject_HEAD_INIT(nullptr)},
    .tp_name = "arolla.abc.operator._OperatorCallDescriptor",
    .tp_basicsize = sizeof(PyOperatorCallDescriptorObject),
    .tp_dealloc = PyOperatorCallDescriptor_dealloc,
    .tp_vectorcall_offset =
        offsetof(PyOperatorCallDescriptorObject, vectorcall),
    .tp_call = PyVectorcall_Call,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_VECTORCALL |
                Py_TPFLAGS_IMMUTABLETYPE | Py_TPFLAGS_METHOD_DESCRIPTOR |
                Py_TPFLAGS_DISALLOW_INSTANTIATION,
    .tp_doc = "Descriptor for Operator.__call__.",
    .tp_descr_get = PyOperatorCallDescriptor_descr_get,
};

// def internal_make_op_call_descriptor(proxy_factory, /)
PyObject* absl_nullable PyInternalMakeOpCallDescriptor(
    PyObject* /*self*/, PyObject* py_proxy_factory) {
  DCheckPyGIL();
  if (PyType_Ready(&PyOperatorCallDescriptor_Type) < 0) {
    return nullptr;
  }
  auto* descriptor = PyObject_New(PyOperatorCallDescriptorObject,
                                  &PyOperatorCallDescriptor_Type);
  if (descriptor == nullptr) {
    return nullptr;
  }
  descriptor->vectorcall = &PyOperatorCallDescriptor_vectorcall;
  descriptor->py_proxy_factory = Py_NewRef(py_proxy_factory);
  return reinterpret_cast<PyObject*>(descriptor);
}

}  // namespace

const PyMethodDef kDefPyMakeOperatorNode = {
    "make_operator_node",
    reinterpret_cast<PyCFunction>(&PyMakeOperatorNode),
    METH_FASTCALL,
    ("make_operator_node(op, inputs=(), /)\n"
     "--\n\n"
     "Returns an operator node with the given operator and inputs.\n\n"
     "This function validates the dependencies and infers the node\n"
     "attributes.\n\n"
     "Args:\n"
     "  op: An operator.\n"
     "  inputs: Node inputs that will be attached as-is."),
};

const PyMethodDef kDefPyUnsafeMakeOperatorNode = {
    "unsafe_make_operator_node",
    reinterpret_cast<PyCFunction>(&PyUnsafeMakeOperatorNode),
    METH_FASTCALL,
    ("unsafe_make_operator_node(op, inputs=(), /)\n"
     "--\n\n"
     "Returns an operator node with the given operator and inputs.\n\n"
     "NOTE: Only use this function if you know what you're doing. This\n"
     "function does not validate the input dependencies and does not\n"
     "perform attribute inference.\n\n"
     "Args:\n"
     "  op: An operator.\n"
     "  inputs: Node inputs that will be attached as-is. Must match\n"
     "    with the operator's signature."),
};

const PyMethodDef kDefPyBindOp = {
    "bind_op",
    reinterpret_cast<PyCFunction>(&PyBindOp),
    METH_FASTCALL | METH_KEYWORDS,
    ("bind_op(op, /, *args, **kwargs)\n"
     "--\n\n"
     "Returns an operator node with a specific operator and arguments."),
};

const PyMethodDef kDefPyAuxBindArguments = {
    "aux_bind_arguments",
    reinterpret_cast<PyCFunction>(&PyAuxBindArguments),
    METH_FASTCALL | METH_KEYWORDS,
    ("aux_bind_arguments(op_or_signature, /, *args, **kwargs)\n"
     "--\n\n"
     "Returns the arguments bound to the operator or operator signature.\n"
     "NOTE: The behaviour of this function depends on `signature.aux_policy`."),
};

const PyMethodDef kDefPyAuxBindOp = {
    "aux_bind_op",
    reinterpret_cast<PyCFunction>(&PyAuxBindOp),
    METH_FASTCALL | METH_KEYWORDS,
    ("aux_bind_op(op, /, *args, **kwargs)\n"
     "--\n\n"
     "Returns an operator node with a specific operator and arguments.\n"
     "NOTE: The behaviour of this function depends on `signature.aux_policy`."),
};

const PyMethodDef kDefPyInternalMakeOpCallDescriptor = {
    "internal_make_op_call_descriptor",
    &PyInternalMakeOpCallDescriptor,
    METH_O,
    ("internal_make_op_call_descriptor(proxy_factory, /)\n"
     "--\n\n"
     "Returns a descriptor for Operator.__call__.\n\n"
     "`op(*args, **kwargs)` is equivalent to `aux_bind_op(op, *args, "
     "**kwargs)`,\n"
     "and accessing `op.__call__` returns `proxy_factory(op)`."),
};

const PyMethodDef kDefPyAuxGetPythonSignature = {
    "aux_get_python_signature",
    &PyAuxGetPythonSignature,
    METH_O,
    ("aux_get_python_signature(op, /)\n"
     "--\n\n"
     "Returns a \"python\" signature of the operator.\n"
     "NOTE: The behaviour of this function depends on `signature.aux_policy`."),
};

}  // namespace arolla::python
