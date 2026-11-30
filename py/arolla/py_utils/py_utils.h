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
#ifndef PY_AROLLA_PY_UTILS_PY_UTILS_H_
#define PY_AROLLA_PY_UTILS_PY_UTILS_H_

#include <Python.h>

static_assert(PY_VERSION_HEX >= 0x030D0000,
              "Python 3.13 or higher is required.");

#include <cstddef>
#include <optional>

#include "absl/base/attributes.h"
#include "absl/base/nullability.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "absl/types/source_location.h"
#include "absl/types/span.h"
#include "arolla/util/cancellation.h"
#include "arolla/util/status.h"
#include "py/arolla/py_utils/py_object_ptr_impl.h"

namespace arolla::python {

// Sets a python error based on absl::Status. If the provided status has a
// Python exception attached, the status.message() is 1) ignored in the case of
// 'arolla.py_utils.PyException' and 2) used as the main error in the case of
// 'arolla.py_utils.PyExceptionCause'. For more information, please see the
// py_object_as_status_payload.h.
//
// Returns nullptr to make it easier to use with ASSIGN_OR_RETURN and
// RETURN_IF_ERROR.
// Examples:
// ASSIGN_OR_RETURN(auto res, CallFn(), SetPyErrFromStatus(_));
// RETURN_IF_ERROR(CallFn()).With(SetPyErrFromStatus);
// In case a different value needs to be returned, one can use
// ASSIGN_OR_RETURN(auto res, CallFn(), (SetPyErrFromStatus(_), -1));
//
// NOTE: This function expects that !status.ok().
//
// IMPORTANT: This functions requires that the current thread is ready to call
// the Python C API (see AcquirePyGIL for extra information).
std::nullptr_t SetPyErrFromStatus(const absl::Status& status);

// Returns an absl::Status object with the Python exception attached as a
// payload 'arolla.py_utils.PyExceptionCause' (for more information, please see
// the py_object_as_status_payload.h). If there is no active Python exception,
// the function will return absl::OkStatus.
//
// IMPORTANT: This functions requires that the current thread is ready to call
// the Python C API (see AcquirePyGIL for extra information).
//
absl::Status StatusCausedByPyErr(
    absl::StatusCode code, absl::string_view message,
    absl::SourceLocation location = absl::SourceLocation::current());

// Returns an absl::Status object with the Python exception attached as a
// payload 'arolla.py_utils.PyException' (for more information, please see
// the py_object_as_status_payload.h). If there is no active Python exception,
// the function will return absl::OkStatus.
//
// IMPORTANT: This functions requires that the current thread is ready to call
// the Python C API (see AcquirePyGIL for extra information).
//
absl::Status StatusWithRawPyErr(
    absl::StatusCode code, absl::string_view message,
    absl::SourceLocation location = absl::SourceLocation::current());

// Returns an InvalidArgument error that SetPyErrFromStatus raises as a Python
// TypeError(message), with `cause` (if non-OK) attached as `__cause__`.
//
// Example usage:
//
//   return arolla::python::TypeError("expected a callable");
//
//   return arolla::python::TypeError("outer message",
//                                    arolla::CausedBy(std::move(cause)));
//
absl::Status TypeError(
    absl::string_view message, CausedBy cause = CausedBy(absl::OkStatus()),
    absl::SourceLocation location = absl::SourceLocation::current());

// An assertion check that the current thread is ready to call Python C API.
inline void DCheckPyGIL() { DCHECK(PyGILState_Check()); }

// A convenient RAII-style guard to ensure that the current thread is ready to
// call the Python C API.
//
// An analogue of:
//
//   {
//     auto gil_state = PyGILState_Ensure();
//     /* python action */
//     PyGILState_Release(gil_state);
//   }
//
// The implementation is based on PyGILState_Ensure()
//
//   https://docs.python.org/3/c-api/init.html#c.PyGILState_Ensure
//
// and inherits its properties. In particular:
//
//  * You can instantiate nested AcquirePyGIL and ReleasePyGIL guards
//    (it doesn't lead to deadlocks).
//
//  * Instantiating a guard when the runtime is finalizing will terminate
//    the thread.
//
class [[nodiscard]] AcquirePyGIL {
 public:
  AcquirePyGIL() : gil_state_(PyGILState_Ensure()) {}

  ~AcquirePyGIL() { PyGILState_Release(gil_state_); }

  // Non-movable & non-copyable.
  AcquirePyGIL(const AcquirePyGIL&) = delete;
  AcquirePyGIL& operator=(const AcquirePyGIL&) = delete;

 private:
  PyGILState_STATE gil_state_;
};

// A convenience RAII-style guard to lift GIL and allow some other python
// thread to make actions.
//
// An analogue of:
//
//   {
//     auto tstate = PyEval_SaveThread();
//     /* some blocking operation, like I/O */
//     PyEval_RestoreThread(tstate);
//   }
//
// The implementation is based on PyEval_SaveThread()
//
//   https://docs.python.org/3/c-api/init.html#c.PyEval_SaveThread
//
class [[nodiscard]] ReleasePyGIL {
 public:
  // Release previously acquired GIL.
  ReleasePyGIL() : thread_state_(PyEval_SaveThread()) {}

  // Re-acquire GIL.
  ~ReleasePyGIL() { PyEval_RestoreThread(thread_state_); }

  // Non-movable & non-copyable.
  ReleasePyGIL(const ReleasePyGIL&) = delete;
  ReleasePyGIL& operator=(const ReleasePyGIL&) = delete;

 private:
  PyThreadState* thread_state_;
};

// A throttled GIL release that gives other Python threads a chance to run, but
// only if at least 1ms has elapsed since the last yield on any thread.
//
// Use this in hot paths where you want to stay responsive to other Python
// threads without paying the full cost of a GIL release/reacquire cycle on
// every call.
//
// IMPORTANT: This functions requires that the current thread is ready to call
// the Python C API (see AcquirePyGIL for extra information).
//
void YieldPyGIL();

// A smart-pointer that holds a reference to a ::PyObject.
//
// PyObjectPtr increases the reference count of the python object when it is
// copied, and decreases it when it is destroyed or assigned a new value.
//
// PyObjectPtr can be constructed from a raw pointer using:
//
//   PyObjectPtr::Own(ptr)
//     Transfers ownership from the caller to the smart-pointer.
//
//   PyObjectPtr::NewRef(ptr)
//     Creates a new reference, keeping the caller's reference alive.
//
// IMPORTANT: This class never acquires the GIL itself. Any operation that
// touches the reference count requires the caller to hold the GIL. This is
// enforced by DCheckPyGIL() in debug builds.
//
// Use PyObjectPtr only where you fully control its lifetime; e.g., as a local
// variable or as a member of an object that is always destroyed with the GIL
// held.
//
// If you need to pass a reference to a Python object to C++ code that is
// unaware of the Python runtime, and you cannot control when or on which thread
// it will be destroyed (e.g., async callbacks or absl::Status payloads), use
// PyObjectHolder instead (see py_object_bridge.h), which can be safely
// destroyed without the GIL.
//
// The interface:
//
//   static Own(PyObject* ptr):
//     Returns a smart-pointer that takes over the given pointer *without*
//     increasing the reference count, i.e., it steals the reference.
//
//   static NewRef(PyObject* /*nullable*/ ptr):
//     Returns a smart-pointer to the given object *with* increasing the
//     reference count, i.e., the given pointer is treated as a borrowed
//     reference.
//
//   get():
//     Returns a raw pointer to the managed PyObject.
//
//   release():
//     Releases the managed object without decrementing the reference count.
//
//   reset()
//     Resets the state of the smart-pointer.
//
//   The smart-pointer class is default constructable, movable and copyable.
//   It also supports comparison with nullptr.
//
class ABSL_NULLABILITY_COMPATIBLE PyObjectPtr;

namespace py_utils_internal {

struct PyObjectPtrTraits {
  struct GILGuardType {
    GILGuardType() { DCheckPyGIL(); }
  };
  using PyObjectType = PyObject;
  ABSL_ATTRIBUTE_ALWAYS_INLINE void inc_ref(PyObject* ptr) { Py_INCREF(ptr); }
  ABSL_ATTRIBUTE_ALWAYS_INLINE void dec_ref(PyObject* ptr) { Py_DECREF(ptr); }
};

}  // namespace py_utils_internal

// Definition of PyObject.
class ABSL_NULLABILITY_COMPATIBLE PyObjectPtr final
    : public py_object_ptr_impl_internal::BasePyObjectPtr<
          PyObjectPtr, py_utils_internal::PyObjectPtrTraits> {
 public:
  using py_object_ptr_impl_internal::BasePyObjectPtr<
      PyObjectPtr, py_utils_internal::PyObjectPtrTraits>::BasePyObjectPtr;
};

// A cancellation scope for the Python environment.
//
// It's recommended to declare a cancellation scope as one of
// the early steps in a Python function:
//
//   PyObject* PyMyFunction(PyObject* self, PyObject* arg) {
//     DCheckPyGIL();
//     PyCancellationScope cancellation_scope;
//     ...
//   };
//
// If an active cancellation scope exists for the current thread, it will be
// retained (even if the cancellation context itself is `nullptr`). Otherwise,
// if the computation occurs on Python's main thread, a cancellation context
// will be created based on SIGINT handling, similar to Python's
// KeyboardInterrupt handling.
class [[nodiscard]] PyCancellationScope {
 public:
  PyCancellationScope() noexcept;
  ~PyCancellationScope() noexcept;

 private:
  std::optional<CancellationContext::ScopeGuard> scope_;
};

// A wrapper for PyErr_GetRaisedException that returns the Python exception
// (including the traceback) stored as a PyObjectPtr.
PyObjectPtr absl_nullable PyErr_FetchRaisedException();

// A wrapper for PyErr_SetRaisedException.
std::nullptr_t PyErr_RestoreRaisedException(  // clang-format hint
    PyObjectPtr absl_nullable py_exception);

// A wrapper for PyException_SetCause() and PyException_SetContext() that
// assigns both `__cause__` and `__context__`.
void PyException_SetCauseAndContext(  // clang-format hint
    PyObject* absl_nonnull py_exception,
    PyObjectPtr absl_nullable py_exception_cause);

// Returns an attribute of a type's method/attribute through the MRO. This
// function doesn't trigger the attribute's descriptor (the `__get__` method).
//
// If an attribute is not found, this function only returns nullptr.
//
// Note: This method never raises any python exceptions.
PyObjectPtr absl_nullable PyType_LookupMemberOrNull(
    PyTypeObject* absl_nonnull py_type, PyObject* absl_nonnull py_str_attr);

// Returns `true` and initializes `result` to point to the items stored in
// `py_obj` if it is a tuple (or list); otherwise, returns `false`.
//
// Note: This method does not raise any Python exceptions.
bool PyTuple_AsSpan(PyObject* absl_nullable py_obj,
                    absl::Span<PyObject* absl_nonnull>* absl_nonnull result);

// Returns the attribute corresponding to the given "member" and "self".
//
// When you access a method through an object instance in Python, as in
//
//   bound_method = obj.method
//
// what you get is a `<bound method ...>`. You can invoke it like a function
// without additional arguments, using `bound_method()`, and it will retain its
// association with `obj`.
//
// This function helps to replicate this behavior: given a type member
// `type.method` and an instance `obj`, it creates
//
//   bound_method = bind_member(type.member, obj)
//
// which is equivalent to `obj.method`.
//
// (More generically, this function handles the python descriptors:
//  https://docs.python.org/3/howto/descriptor.html)
PyObjectPtr absl_nullable PyObject_BindMember(  // clang-format hint
    PyObjectPtr absl_nonnull&& py_member, PyObject* absl_nonnull self);

// Calls the "member" with the given arguments.
PyObjectPtr absl_nullable PyObject_CallMember(  // clang-format hint
    PyObjectPtr absl_nonnull&& py_member, PyObject* absl_nonnull self,
    PyObject* absl_nonnull args, PyObject* absl_nullable kwargs);

// Calls the "member" with the given arguments; args[0] has to be "self".
// See: PyObject_VectorcallMethod().
PyObjectPtr absl_nullable PyObject_VectorcallMember(
    PyObjectPtr absl_nonnull&& py_member,
    PyObject* absl_nonnull* absl_nonnull args, size_t nargsf,
    PyObject* absl_nullable kwnames);

// Adds a note to the active exception.
//
// Important: This functions should be called only when there is an active
// exception, i.e. PyErr_Occurred() != nullptr.
std::nullptr_t PyErr_AddNote(absl::string_view note);

// An analogue of PyErr_Format() that makes it work like:
//
//   raise NewException(...) from active_exception
//
// Always returns nullptr for compatibility with PyErr_Format().
//
// Important: This functions should be called only when there is an active
// exception, i.e. PyErr_Occurred() != nullptr.
std::nullptr_t PyErr_FormatFromCause(PyObject* absl_nonnull py_exc,
                                     const char* absl_nonnull format, ...);

// Add (function_name, file_name, line) to the traceback of the active
// exception. Return true, if the operation was successful. column = -1 is
// interpreted as "no column info".
bool PyTraceback_Add(const char* absl_nonnull function_name,
                     const char* absl_nonnull file_name, int line,
                     int column = -1);

// Source location information captured from the Python call stack.
struct PySourceLocation {
  PyObjectPtr code;  // PyCodeObject*
  int lasti;
};

// Walks the Python frame stack from the current frame up to (but not including)
// stop_frame, skipping frames marked with _arolla_tracebackhide_. Returns the
// source location of the first non-hidden frame, or std::nullopt if none found.
//
// Never sets Python exceptions.
std::optional<PySourceLocation> CurrentPySourceLocation(
    PyFrameObject* absl_nullable stop_frame = nullptr);

}  // namespace arolla::python

#endif  // PY_AROLLA_PY_UTILS_PY_UTILS_H_
