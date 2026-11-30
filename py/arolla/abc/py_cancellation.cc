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
#include "py/arolla/abc/py_cancellation.h"

#include <Python.h>

#include <array>
#include <atomic>
#include <memory>
#include <utility>

#include "absl/base/nullability.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "arolla/util/cancellation.h"
#include "arolla/util/refcount_ptr.h"
#include "py/arolla/py_utils/py_cancellation_controller.h"
#include "py/arolla/py_utils/py_object_bridge.h"
#include "py/arolla/py_utils/py_utils.h"

// Py_BEGIN_CRITICAL_SECTION is available in Python 3.13+.
// Earlier versions do not support free threading and rely on the GIL.
#if PY_VERSION_HEX < 0x030d0000
#define Py_BEGIN_CRITICAL_SECTION(op) {
#define Py_END_CRITICAL_SECTION() }
#endif

namespace arolla::python {
namespace {

// Forward declare.
extern PyTypeObject PyCancellationContext_Type;
extern PyTypeObject PyCancellationContextSubscription_Type;

extern bool Init();
extern PyObject* PyCancellationContextSubscription_new(
    CancellationContext& cancellation_context, PyObject* py_callback);

// CancellationContext representation for python.
struct PyCancellationContextObject final {
  struct Fields {
    CancellationContextPtr absl_nonnull cancellation_context;
  };
  PyObject_HEAD;
  union {  // Constructed and destroyed manually.
    Fields fields;
  };
};

PyCancellationContextObject::Fields& PyCancellationContext_fields(
    PyObject* self) {
  DCHECK_EQ(Py_TYPE(self), &PyCancellationContext_Type);
  return reinterpret_cast<PyCancellationContextObject*>(self)->fields;
}

PyObject* PyCancellationContext_new(
    CancellationContextPtr cancellation_context) {
  if (!Init()) {
    return nullptr;
  }
  PyObject* self =
      PyCancellationContext_Type.tp_alloc(&PyCancellationContext_Type, 0);
  if (self == nullptr) {
    return nullptr;
  }
  new (&PyCancellationContext_fields(self))
      PyCancellationContextObject::Fields{std::move(cancellation_context)};
  return self;
}

PyObject* PyCancellationContext_new(PyTypeObject* /*type*/,
                                    PyObject* py_tuple_args,
                                    PyObject* py_dict_kwargs) {
  DCheckPyGIL();
  constexpr std::array<const char*, 2> kwlist = {"parent", nullptr};
  PyObject* py_parent = Py_None;
  if (!PyArg_ParseTupleAndKeywords(py_tuple_args, py_dict_kwargs,
                                   "|O:arolla.abc.CancellationContext.__new__",
                                   (char**)kwlist.data(), &py_parent)) {
    return nullptr;
  }
  CancellationContextPtr parent;
  if (py_parent != Py_None) {
    if (!IsPyCancellationContext(py_parent)) {
      return PyErr_Format(PyExc_TypeError,
                          "arolla.abc.CancellationContext.__new__() expected "
                          "a cancellation context, got parent: %s",
                          Py_TYPE(py_parent)->tp_name);
    }
    parent = PyCancellationContext_fields(py_parent).cancellation_context;
  }
  return PyCancellationContext_new(
      CancellationContext::Derive(std::move(parent)));
}

void PyCancellationContext_dealloc(PyObject* self) {
  std::destroy_at(&PyCancellationContext_fields(self));
  Py_TYPE(self)->tp_free(self);
}

PyObject* PyCancellationContext_repr(PyObject* self) {
  const auto& cancellation_context =
      PyCancellationContext_fields(self).cancellation_context;
  return PyUnicode_FromFormat(
      "<CancellationContext(addr=%p, cancelled=%s)>",
      cancellation_context.get(),
      (cancellation_context != nullptr && cancellation_context->Cancelled()
           ? "True"
           : "False"));
}

PyObject* PyCancellationContext_cancel(PyObject* self, PyObject* py_tuple_args,
                                       PyObject* py_dict_kwargs) {
  constexpr std::array<const char*, 2> kwlist = {"msg", nullptr};
  const char* msg = "";
  if (!PyArg_ParseTupleAndKeywords(py_tuple_args, py_dict_kwargs,
                                   "|s:arolla.abc.CancellationContext.cancel",
                                   (char**)kwlist.data(), &msg)) {
    return nullptr;
  }
  PyCancellationContext_fields(self).cancellation_context->Cancel(
      absl::CancelledError(msg));
  Py_RETURN_NONE;
}

PyObject* PyCancellationContext_cancelled(PyObject* self,
                                          PyObject* /*py_arg*/) {
  return PyBool_FromLong(
      PyCancellationContext_fields(self).cancellation_context->Cancelled());
}

PyObject* PyCancellationContext_raise_if_cancelled(PyObject* self,
                                                   PyObject* /*py_arg*/) {
  auto status =
      PyCancellationContext_fields(self).cancellation_context->GetStatus();
  if (!status.ok()) {
    return SetPyErrFromStatus(status);
  }
  Py_RETURN_NONE;
}

PyObject* PyCancellationContext_subscribe(PyObject* self,
                                          PyObject* py_callback) {
  DCheckPyGIL();
  if (!PyCallable_Check(py_callback)) {
    return PyErr_Format(
        PyExc_TypeError,
        "arolla.abc.CancellationContext.subscribe() expected a callable, "
        "got callback: %s",
        Py_TYPE(py_callback)->tp_name);
  }
  return PyCancellationContextSubscription_new(
      *PyCancellationContext_fields(self).cancellation_context, py_callback);
}

PyMethodDef kPyCancellationContext_methods[] = {
    {
        "cancel",
        reinterpret_cast<PyCFunction>(&PyCancellationContext_cancel),
        METH_VARARGS | METH_KEYWORDS,
        ("cancel($self, /, msg='')\n"
         "--\n\n"
         "Cancels the context."),
    },
    {
        "cancelled",
        &PyCancellationContext_cancelled,
        METH_NOARGS,
        ("cancelled($self, /)\n"
         "--\n\n"
         "Returns `True` if the context is cancelled."),
    },
    {
        "raise_if_cancelled",
        &PyCancellationContext_raise_if_cancelled,
        METH_NOARGS,
        ("raise_if_cancelled($self, /)\n"
         "--\n\n"
         "Raises an exception if the context is cancelled."),
    },
    {
        "subscribe",
        &PyCancellationContext_subscribe,
        METH_O,
        ("subscribe($self, callback, /)\n"
         "--\n\n"
         "Subscribes a callback to be invoked when the context is "
         "cancelled.\n\n"
         "The callback stays subscribed until `unsubscribe()` is called or\n"
         "the returned subscription object is destroyed. If the context is\n"
         "already cancelled, the callback is invoked immediately.\n\n"
         "NOTE: Unlike in C++, unsubscribing (or destroying the subscription)\n"
         "during cancellation may prevent the callback from being invoked,\n"
         "e.g., if another callback unsubscribes it.\n\n"
         "Example:\n"
         "  with cancellation_context.subscribe(callback):\n"
         "    ..."),
    },
    {nullptr} /* sentinel */
};

PyTypeObject PyCancellationContext_Type = {
    .ob_base = {PyObject_HEAD_INIT(nullptr)},
    .tp_name = "arolla.abc.CancellationContext",
    .tp_basicsize = sizeof(PyCancellationContextObject),
    .tp_dealloc = PyCancellationContext_dealloc,
    .tp_repr = PyCancellationContext_repr,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc =
        ("CancellationContext(parent=None)\n"
         "--\n\n"
         "A cancellation context class.\n\n"
         "Cancellation context is a primitive for signaling cancellation\n"
         "across multiple control flows.\n\n"
         "The constructor takes an optional argument `parent`; if it is not\n"
         "None, the constructor returns a derived cancellation context. This\n"
         "derived context is cancelled when it is cancelled directly or when\n"
         "the parent context is cancelled, whichever occurs first.\n\n"
         "To make a cancellation context 'current' within the current control\n"
         "flow, use `arolla.abc.run_in_cancellation_context()`. To work with\n"
         "the current cancellation context, use:\n\n"
         "  * arolla.abc.current_cancellation_context()\n"
         "  * arolla.abc.raise_if_cancelled()\n"
         "  * arolla.abc.cancelled()\n"
         "  * arolla.abc.subscribe_to_cancellation()\n\n"
         "It's safe to share a cancellation context object between threads."),
    .tp_methods = kPyCancellationContext_methods,
    .tp_new = PyCancellationContext_new,
};

// Shared state between `arolla.abc.CancellationContext.Subscription` and
// the C++ cancellation callback.
//
// The Python callback is owned by the subscription object, allowing Python's
// cyclic garbage collector to break reference cycles (e.g., when the callback
// is a bound method of an object that owns the subscription).
//
// Invariants:
//  * `py_callback` (if not null) is logically owned by the subscription
//    and must be reported in `tp_traverse`.
//  * `py_callback` is only modified by Python-attached threads, ensuring
//    it remains stable during garbage collection.
struct SubscriptionState final : RefcountedBase {
  explicit SubscriptionState(PyObject* absl_nonnull py_callback) noexcept
      : py_callback(py_callback) {}

  ~SubscriptionState() noexcept {
    DCHECK(py_callback.load(std::memory_order_relaxed) == nullptr);
  }

  // Takes the callback; returns nullptr if it has already been taken.
  PyObjectPtr absl_nullable StealPyCallback() noexcept {
    DCheckPyGIL();
    return PyObjectPtr::Own(
        py_callback.exchange(nullptr, std::memory_order_acq_rel));
  }

  std::atomic<PyObject*> py_callback;
};

// Dispatches the callback, unless it has been unsubscribed.
//
// NOTE: This differs from C++ `CancellationContext::Subscription`. If
// the cancellation has been triggered, but the subscription object is
// destroyed (or unsubscribed) before the callback runs, the callback is not
// invoked. This is because the callback is taken from the shared state only
// by threads attached to the Python interpreter. Taking it on the cancelling
// thread instead could race with the garbage collector and let the callback
// observe objects that the garbage collector has already partially cleared.
void DispatchSubscriptionCallback(
    RefcountPtr<SubscriptionState> absl_nonnull state) {
  py_object_bridge::DispatchAction([state = std::move(state)] {
    auto py_callback = state->StealPyCallback();
    if (py_callback == nullptr) {
      return;
    }
    auto py_result = PyObjectPtr::Own(PyObject_CallNoArgs(py_callback.get()));
    if (py_result == nullptr) {
      PyErr_Clear();
      if (PyErr_WarnEx(PyExc_RuntimeWarning, "unhandled exception in callback",
                       0) < 0) {
        PyErr_Clear();
      }
    }
  });
}

// CancellationContext.Subscription representation for python.
struct PyCancellationContextSubscriptionObject final {
  struct Fields {
    CancellationContext::Subscription subscription;
    RefcountPtr<SubscriptionState> absl_nonnull state;
  };
  PyObject_HEAD;
  union {  // Constructed and destroyed manually.
    Fields fields;
  };
};

PyCancellationContextSubscriptionObject::Fields&
PyCancellationContextSubscription_fields(PyObject* self) {
  DCHECK_EQ(Py_TYPE(self), &PyCancellationContextSubscription_Type);
  return reinterpret_cast<PyCancellationContextSubscriptionObject*>(self)
      ->fields;
}

PyObject* PyCancellationContextSubscription_new(
    CancellationContext& cancellation_context, PyObject* py_callback) {
  if (!Init()) {
    return nullptr;
  }
  PyObject* self = reinterpret_cast<PyObject*>(
      PyObject_GC_New(PyCancellationContextSubscriptionObject,
                      &PyCancellationContextSubscription_Type));
  if (self == nullptr) {
    return nullptr;
  }
  auto state = RefcountPtr<SubscriptionState>::Make(Py_NewRef(py_callback));
  // NOTE: If the context is already cancelled, `Subscribe()` will invoke
  // the callback inline.
  auto subscription = cancellation_context.Subscribe(
      [state]() mutable { DispatchSubscriptionCallback(std::move(state)); });
  new (&PyCancellationContextSubscription_fields(self))
      PyCancellationContextSubscriptionObject::Fields{std::move(subscription),
                                                      std::move(state)};
  PyObject_GC_Track(self);
  return self;
}

// Unsubscribes the callback and releases it.
void PyCancellationContextSubscription_Unsubscribe(PyObject* self) {
  auto& fields = PyCancellationContextSubscription_fields(self);
  auto removed_py_callback = fields.state->StealPyCallback();
  CancellationContext::Subscription removed_subscription;
  {
    Py_BEGIN_CRITICAL_SECTION(self);
    removed_subscription = std::move(fields.subscription);
    Py_END_CRITICAL_SECTION();
  }
}

int PyCancellationContextSubscription_traverse(PyObject* self, visitproc visit,
                                               void* arg) {
  PyObject* py_callback =
      PyCancellationContextSubscription_fields(self).state->py_callback.load(
          std::memory_order_relaxed);
  Py_VISIT(py_callback);
  return 0;
}

int PyCancellationContextSubscription_clear(PyObject* self) {
  PyCancellationContextSubscription_Unsubscribe(self);
  return 0;
}

void PyCancellationContextSubscription_dealloc(PyObject* self) {
  PyObject_GC_UnTrack(self);
  PyCancellationContextSubscription_Unsubscribe(self);
  std::destroy_at(&PyCancellationContextSubscription_fields(self));
  Py_TYPE(self)->tp_free(self);
}

PyObject* PyCancellationContextSubscription_unsubscribe(PyObject* self,
                                                        PyObject* /*py_arg*/) {
  PyCancellationContextSubscription_Unsubscribe(self);
  Py_RETURN_NONE;
}

PyObject* PyCancellationContextSubscription_enter(PyObject* self,
                                                  PyObject* /*py_arg*/) {
  return Py_NewRef(self);
}

PyObject* PyCancellationContextSubscription_exit(PyObject* self,
                                                 PyObject* /*py_args*/) {
  return PyCancellationContextSubscription_unsubscribe(self, nullptr);
}

PyMethodDef kPyCancellationContextSubscription_methods[] = {
    {
        "unsubscribe",
        &PyCancellationContextSubscription_unsubscribe,
        METH_NOARGS,
        ("unsubscribe($self, /)\n"
         "--\n\n"
         "Unsubscribes the callback from the cancellation context."),
    },
    {
        "__enter__",
        &PyCancellationContextSubscription_enter,
        METH_NOARGS,
        ("__enter__($self, /)\n"
         "--\n\n"
         "Enters the runtime context related to this object."),
    },
    {
        "__exit__",
        &PyCancellationContextSubscription_exit,
        METH_VARARGS,
        ("__exit__($self, /, *exc_details)\n"
         "--\n\n"
         "Exits the runtime context and unsubscribes the callback."),
    },
    {nullptr} /* sentinel */
};

PyTypeObject PyCancellationContextSubscription_Type = {
    .ob_base = {PyObject_HEAD_INIT(nullptr)},
    .tp_name = "arolla.abc.CancellationContext.Subscription",
    .tp_basicsize = sizeof(PyCancellationContextSubscriptionObject),
    .tp_dealloc = PyCancellationContextSubscription_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC,
    .tp_doc = ("Subscription to a cancellation context.\n\n"
               "The callback stays subscribed until `unsubscribe()` is\n"
               "called or the subscription object is destroyed.\n\n"
               "NOTE: Unlike in C++, unsubscribing (or destroying\n"
               "the subscription) during cancellation may prevent\n"
               "the callback from being invoked, e.g., if another\n"
               "callback unsubscribes it.\n\n"
               "Example:\n"
               "  with cancellation_context.subscribe(callback):\n"
               "    ..."),
    .tp_traverse = PyCancellationContextSubscription_traverse,
    .tp_clear = PyCancellationContextSubscription_clear,
    .tp_methods = kPyCancellationContextSubscription_methods,
    .tp_free = PyObject_GC_Del,
};

bool Init() {
  if (!PyType_HasFeature(&PyCancellationContext_Type, Py_TPFLAGS_READY)) {
    if (PyType_Ready(&PyCancellationContextSubscription_Type) < 0) {
      return false;
    }
    if (PyCancellationContext_Type.tp_dict == nullptr) {
      PyCancellationContext_Type.tp_dict = PyDict_New();
      if (PyCancellationContext_Type.tp_dict == nullptr) {
        return false;
      }
    }
    if (PyDict_SetItemString(PyCancellationContext_Type.tp_dict, "Subscription",
                             reinterpret_cast<PyObject*>(
                                 &PyCancellationContextSubscription_Type)) <
        0) {
      return false;
    }
    if (PyType_Ready(&PyCancellationContext_Type) < 0) {
      return false;
    }
  }
  return true;
}

// go/keep-sorted start block=yes newline_separated=yes
// def cancelled() -> bool
PyObject* PyCancelled(PyObject* /*self*/, PyObject* /*py_arg*/) {
  return PyBool_FromLong(Cancelled());
}

// def current_cancellation_context() -> CancellationContext|None
PyObject* PyCurrentCancellationContext(PyObject* /*self*/, PyObject* /*arg*/) {
  auto* cancellation_context =
      CancellationContext::ScopeGuard::current_cancellation_context();
  if (cancellation_context == nullptr) {
    Py_RETURN_NONE;
  }
  return PyCancellationContext_new(
      CancellationContextPtr::NewRef(cancellation_context));
}

// def raise_if_cancelled() -> None
PyObject* PyRaiseIfCancelled(PyObject* /*self*/, PyObject* /*py_arg*/) {
  auto status = CheckCancellation();
  if (!status.ok()) {
    return SetPyErrFromStatus(status);
  }
  Py_RETURN_NONE;
}

// def run_in_cancellation_context(
//     cancellation_context: CancellationContext|None,
//     fn: Callable[..., Any],
//     /,
//     *args: Any,
//     **kwargs: Any
// ) -> Any
PyObject* PyRunInCancellationContext(PyObject* /*self*/, PyObject** py_args,
                                     Py_ssize_t nargs,
                                     PyObject* py_tuple_kwnames) {
  DCheckPyGIL();
  // Parse the arguments.
  if (nargs == 0) {
    PyErr_SetString(
        PyExc_TypeError,
        "arolla.abc.run_in_cancellation_context() missing 2 "
        "required positional arguments: 'cancellation_context', 'fn'");
    return nullptr;
  }
  if (nargs == 1) {
    PyErr_SetString(PyExc_TypeError,
                    "arolla.abc.run_in_cancellation_context() missing 1 "
                    "required positional argument: 'fn'");
    return nullptr;
  }
  CancellationContextPtr cancellation_context;
  auto* py_cancellation_context = py_args[0];
  if (py_cancellation_context == Py_None) {
    // pass
  } else if (Py_IS_TYPE(py_cancellation_context, &PyCancellationContext_Type)) {
    cancellation_context = PyCancellationContext_fields(py_cancellation_context)
                               .cancellation_context;
  } else {
    return PyErr_Format(
        PyExc_TypeError,
        "arolla.abc.run_in_cancellation_context() expected "
        "CancellationContext or None, got cancellation_context: %s",
        Py_TYPE(py_cancellation_context)->tp_name);
  }
  auto* py_fn = py_args[1];
  if (!PyCallable_Check(py_fn)) {
    return PyErr_Format(PyExc_TypeError,
                        "arolla.abc.run_in_cancellation_context() expected "
                        "a callable, got fn: %s",
                        Py_TYPE(py_fn)->tp_name);
  }
  CancellationContext::ScopeGuard cancellation_scope(
      std::move(cancellation_context));
  return PyObject_Vectorcall(py_fn, py_args + 2, nargs - 2, py_tuple_kwnames);
}

// def run_in_default_cancellation_context(
//     fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any
PyObject* PyRunInDefaultCancellationContext(PyObject* /*self*/,
                                            PyObject** py_args,
                                            Py_ssize_t nargs,
                                            PyObject* py_tuple_kwnames) {
  DCheckPyGIL();
  // Parse the arguments.
  if (nargs == 0) {
    PyErr_SetString(
        PyExc_TypeError,
        "arolla.abc.run_in_default_cancellation_context() missing 1 "
        "required positional arguments: 'fn'");
    return nullptr;
  }
  auto* py_fn = py_args[0];
  if (!PyCallable_Check(py_fn)) {
    return PyErr_Format(
        PyExc_TypeError,
        "arolla.abc.run_in_default_cancellation_context() expected "
        "a callable, got fn: %s",
        Py_TYPE(py_fn)->tp_name);
  }
  // Instantiate a base python cancellation scope.
  PyCancellationScope py_cancellation_scope;
  if (CancellationContext::ScopeGuard::current_cancellation_context()) {
    // A context is active; execute the function.
    return PyObject_Vectorcall(py_fn, py_args + 1, nargs - 1, py_tuple_kwnames);
  }
  // No cancellation context found (off Python's main thread?); explicitly
  // create a temporary one.
  CancellationContext::ScopeGuard cancellation_scope;
  return PyObject_Vectorcall(py_fn, py_args + 1, nargs - 1, py_tuple_kwnames);
}

// def simulate_SIGINT() -> None
PyObject* PySimulateSIGINT(PyObject* /*self*/, PyObject* /*py_arg*/) {
  py_cancellation_controller::SimulateSIGINT();
  Py_RETURN_NONE;
}

// go/keep-sorted end

}  // namespace

PyTypeObject* PyCancellationContextType() {
  DCheckPyGIL();
  if (!Init()) {
    return nullptr;
  }
  Py_INCREF(&PyCancellationContext_Type);
  return &PyCancellationContext_Type;
}

bool IsPyCancellationContext(PyObject* absl_nonnull py_cancellation_context) {
  DCheckPyGIL();
  return Py_IS_TYPE(py_cancellation_context, &PyCancellationContext_Type);
}

CancellationContextPtr absl_nullable UnwrapPyCancellationContext(
    PyObject* absl_nonnull py_cancellation_context) {
  DCheckPyGIL();
  if (!IsPyCancellationContext(py_cancellation_context)) {
    PyErr_Format(PyExc_TypeError,
                 "expected arolla.abc.CancellationContext, got %s",
                 Py_TYPE(py_cancellation_context)->tp_name);
    return nullptr;
  }
  return PyCancellationContext_fields(py_cancellation_context)
      .cancellation_context;
}

// go/keep-sorted start block=yes newline_separated=yes
const PyMethodDef kDefPyCancelled = {
    "cancelled",
    &PyCancelled,
    METH_NOARGS,
    ("cancelled()\n"
     "--\n\n"
     "Returns `True` if the current cancellation context is cancelled.\n\n"
     "NOTE: If you use this function within a performance-critical loop,\n"
     "consider storing it in a local variable:\n\n"
     "  cancelled = arolla.abc.cancelled\n"
     "  while ... and not cancelled():\n"
     "    ...\n"),
};

const PyMethodDef kDefPyCurrentCancellationContext = {
    "current_cancellation_context",
    &PyCurrentCancellationContext,
    METH_NOARGS,
    ("current_cancellation_context()\n"
     "--\n\n"
     "Returns the current cancellation context or None."),
};

const PyMethodDef kDefPyRaiseIfCancelled = {
    "raise_if_cancelled",
    &PyRaiseIfCancelled,
    METH_NOARGS,
    ("raise_if_cancelled()\n"
     "--\n\n"
     "Raises an exception if the current cancellation context is cancelled.\n\n"
     "NOTE: If you use this function within a performance-critical loop,\n"
     "consider storing it in a local variable:\n\n"
     "  raise_if_cancelled = arolla.abc.raise_if_cancelled\n"
     "  while ...:\n"
     "    raise_if_cancelled()\n"),
};

const PyMethodDef kDefPyRunInCancellationContext = {
    "run_in_cancellation_context",
    reinterpret_cast<PyCFunction>(&PyRunInCancellationContext),
    METH_FASTCALL | METH_KEYWORDS,
    ("run_in_cancellation_context("
     "cancellation_context, fn, /, *args, **kwargs)\n"
     "--\n\n"
     "Calls `fn(*args, **kwargs)` within the given cancellation context."),
};

const PyMethodDef kDefPyRunInDefaultCancellationContext = {
    "run_in_default_cancellation_context",
    reinterpret_cast<PyCFunction>(&PyRunInDefaultCancellationContext),
    METH_FASTCALL | METH_KEYWORDS,
    ("run_in_default_cancellation_context(fn, /, *args, **kwargs)\n"
     "--\n\n"
     "Runs `fn(*args, **kwargs)` in the default cancellation context.\n\n"
     "The cancellation context is determined as follows:\n"
     "1) Keep the current cancellation context, if available.\n"
     "2) Otherwise, if running on Python's main thread with no\n"
     "   cancellation scope, use a context that reacts to SIGINT.\n"
     "3) Otherwise, create a new cancellation context."),
};

const PyMethodDef kDefPySimulateSIGINT = {
    "simulate_SIGINT",
    &PySimulateSIGINT,
    METH_NOARGS,
    ("simulate_SIGINT()\n"
     "--\n\n"
     "Simulate the effect of SIGINT on the existing cancellation contexts."),
};

// go/keep-sorted end

}  // namespace arolla::python
