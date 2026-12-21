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
#include "arolla/util/refcount_ptr.h"

#include <memory>
#include <sstream>
#include <type_traits>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/cleanup/cleanup.h"
#include "absl/log/check.h"

namespace arolla {
namespace {

using ::testing::IsNull;
using ::testing::Pointer;

struct RefcountedObject : RefcountedBase {
  static int instance_counter;
  int value = 0;

  RefcountedObject() { ++instance_counter; }
  ~RefcountedObject() { --instance_counter; }
};

struct RefcountedObjectWithArgs : RefcountedBase {
  static int instance_counter;
  int x;
  std::unique_ptr<int> non_copyable_y;

  RefcountedObjectWithArgs(int x, std::unique_ptr<int> non_copyable_y)
      : x(x), non_copyable_y(std::move(non_copyable_y)) {
    ++instance_counter;
  }
  ~RefcountedObjectWithArgs() { --instance_counter; }
};

int RefcountedObject::instance_counter;
int RefcountedObjectWithArgs::instance_counter;

using RefcountedObjectPtr = RefcountPtr<RefcountedObject>;
using RefcountedObjectWithArgsPtr = RefcountPtr<RefcountedObjectWithArgs>;

class RefcountPtrTest : public ::testing::Test {
 protected:
  void SetUp() override { ASSERT_EQ(RefcountedObject::instance_counter, 0); }
  void TearDown() override { ASSERT_EQ(RefcountedObject::instance_counter, 0); }
};

static_assert(!std::is_copy_constructible_v<RefcountedBase> &&
              !std::is_copy_assignable_v<RefcountedBase>);
static_assert(!std::is_move_constructible_v<RefcountedBase> &&
              !std::is_move_assignable_v<RefcountedBase>);

TEST(RefcountPtr, Make) {
  auto ptr = RefcountedObjectWithArgsPtr::Make(2, std::make_unique<int>(3));
  EXPECT_EQ(RefcountedObjectWithArgs::instance_counter, 1);
  EXPECT_EQ(ptr->x, 2);
  const std::unique_ptr<int>& non_copyable_y = ptr->non_copyable_y;
  EXPECT_EQ(*non_copyable_y, 3);
}

TEST(RefcountPtr, MakeT) {
  class Class : public RefcountedBase {
   public:
    explicit Class(int state) : state_(state) {}
    virtual ~Class() = default;

    int state() const { return state_; }

   private:
    int state_;
  };

  class Subclass : public Class {
   public:
    Subclass(int state, int substate) : Class(state), substate_(substate) {}
    int substate() const { return substate_; }

   private:
    int substate_;
  };

  RefcountPtr<Class> sub_ptr = RefcountPtr<Class>::Make<Subclass>(2, 3);
  EXPECT_EQ(sub_ptr->state(), 2);
  ASSERT_NE(dynamic_cast<Subclass*>(sub_ptr.get()), nullptr);
  EXPECT_EQ(dynamic_cast<Subclass*>(sub_ptr.get())->substate(), 3);
}

TEST(RefcountPtr, Own) {
  auto unique_ptr = std::make_unique<RefcountedObject>();
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  auto* raw_ptr = unique_ptr.get();
  auto ptr = RefcountedObjectPtr::Own(std::move(unique_ptr));
  EXPECT_THAT(ptr, Pointer(raw_ptr));
}

TEST(RefcountPtr, OwnNullptr) {
  auto ptr = RefcountedObjectPtr::Own(std::unique_ptr<RefcountedObject>());
  EXPECT_THAT(ptr, IsNull());
}

TEST(RefcountPtr, UnsafeTryMakeRefcountPtr) {
  EXPECT_THAT(UnsafeTryMakeRefcountPtr<RefcountedObject>(nullptr), IsNull());
  auto ptr = RefcountedObjectPtr::Make();
  EXPECT_THAT(UnsafeTryMakeRefcountPtr(ptr.get()), Pointer(ptr.get()));
}

TEST(RefcountPtr, UnsafeTryMakeRefcountPtr_ZeroRefcount) {
  // During the destruction, the reference count is zero, while the object's
  // memory is still valid.
  struct Object : RefcountedBase {
    bool* try_new_ref_succeeded;
    ~Object() {
      *try_new_ref_succeeded = (UnsafeTryMakeRefcountPtr(this) != nullptr);
    }
  };
  bool try_new_ref_succeeded = true;
  auto ptr = RefcountPtr<Object>::Make();
  ptr->try_new_ref_succeeded = &try_new_ref_succeeded;
  ptr.reset();
  EXPECT_FALSE(try_new_ref_succeeded);
}

TEST(RefcountPtr, UnsafeIsUnique) {
  EXPECT_FALSE(UnsafeIsUnique(RefcountedObjectPtr()));
  EXPECT_FALSE(UnsafeIsUnique(RefcountedObjectPtr(nullptr)));

  auto ptr = RefcountedObjectPtr::Make();
  EXPECT_TRUE(UnsafeIsUnique(ptr));

  {
    auto copy = ptr;
    EXPECT_FALSE(UnsafeIsUnique(ptr));
    EXPECT_FALSE(UnsafeIsUnique(copy));

    RefcountPtr<const RefcountedObject> const_copy = ptr;
    EXPECT_FALSE(UnsafeIsUnique(const_copy));
  }
  EXPECT_TRUE(UnsafeIsUnique(ptr));

  RefcountPtr<const RefcountedObject> const_ptr = std::move(ptr);
  EXPECT_FALSE(UnsafeIsUnique(ptr));  // NOLINT(bugprone-use-after-move)
  EXPECT_TRUE(UnsafeIsUnique(const_ptr));
}

TEST(RefcountPtr, UnsafeResetIfNotUnique) {
  RefcountedObjectPtr null_ptr;
  EXPECT_TRUE(UnsafeResetIfNotUnique(null_ptr));
  EXPECT_THAT(null_ptr, IsNull());

  auto ptr = RefcountedObjectPtr::Make();
  auto* raw_ptr = ptr.get();
  EXPECT_FALSE(UnsafeResetIfNotUnique(ptr));
  EXPECT_THAT(ptr, Pointer(raw_ptr));
  EXPECT_EQ(RefcountedObject::instance_counter, 1);

  RefcountPtr<const RefcountedObject> const_copy = ptr;
  EXPECT_TRUE(UnsafeResetIfNotUnique(const_copy));
  EXPECT_THAT(const_copy, IsNull());
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  EXPECT_TRUE(UnsafeResetIfNotUnique(const_copy));

  EXPECT_FALSE(UnsafeResetIfNotUnique(ptr));
  EXPECT_THAT(ptr, Pointer(raw_ptr));
  ptr.reset();
  EXPECT_EQ(RefcountedObject::instance_counter, 0);
}

TEST(RefcountPtr, NewRef) {
  auto unique_ptr = std::make_unique<RefcountedObject>();
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  auto* raw_ptr = unique_ptr.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr));
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  auto ptr2 = RefcountedObjectPtr::NewRef(raw_ptr);
  EXPECT_THAT(ptr2.get(), Pointer(raw_ptr));
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  ptr1.reset();
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
  ptr2.reset();
  EXPECT_EQ(RefcountedObject::instance_counter, 0);
}

TEST(RefcountPtr, NewRefNullptr) {
  auto ptr = RefcountedObjectPtr::NewRef(nullptr);
  EXPECT_THAT(ptr, IsNull());
}

TEST(RefcountPtr, DefaultConstructor) {
  EXPECT_THAT(RefcountedObjectPtr(), IsNull());
}

TEST(RefcountPtr, NullptrConstructor) {
  EXPECT_THAT(RefcountedObjectPtr(nullptr), IsNull());
}

TEST(RefcountPtr, CopyConstructor) {
  auto unique_ptr = std::make_unique<RefcountedObject>();
  auto* raw_ptr = unique_ptr.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr));
  auto ptr2 = ptr1;
  EXPECT_THAT(ptr2, Pointer(raw_ptr));
}

TEST(RefcountPtr, CopyConstructorNullptr) {
  auto ptr1 = RefcountedObjectPtr{};
  auto ptr2 = ptr1;
  EXPECT_THAT(ptr2, IsNull());
}

TEST(RefcountPtr, MoveConstructor) {
  auto unique_ptr = std::make_unique<RefcountedObject>();
  auto* raw_ptr = unique_ptr.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr));
  auto ptr2 = std::move(ptr1);
  EXPECT_THAT(ptr2, Pointer(raw_ptr));
}

TEST(RefcountPtr, MoveConstructorNullptr) {
  auto ptr1 = RefcountedObjectPtr();
  auto ptr2 = std::move(ptr1);
  EXPECT_THAT(ptr2, IsNull());
}

TEST(RefcountPtr, ConvertingCopyConstructor) {
  struct Derived : RefcountedObject {};
  // Copy-constructs RefcountPtr<const Base> from RefcountPtr<Derived>.
  auto derived = RefcountPtr<Derived>::Make();
  RefcountPtr<const RefcountedObject> base = derived;
  EXPECT_THAT(base, Pointer(derived.get()));
}

TEST(RefcountPtr, ConvertingMoveConstructor) {
  struct Derived : RefcountedObject {};
  // Move-constructs RefcountPtr<const Base> from RefcountPtr<Derived>.
  auto derived = RefcountPtr<Derived>::Make();
  auto* raw_ptr = derived.get();
  RefcountPtr<const RefcountedObject> base = std::move(derived);
  EXPECT_THAT(derived, IsNull());  // NOLINT(bugprone-use-after-move)
  EXPECT_THAT(base, Pointer(raw_ptr));
}

TEST(RefcountPtr, CopyOperator) {
  auto unique_ptr1 = std::make_unique<RefcountedObject>();
  auto* raw_ptr1 = unique_ptr1.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr1));
  ptr1 = ptr1;
  ASSERT_THAT(ptr1, Pointer(raw_ptr1));
  auto ptr2 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  ptr2 = ptr1;
  ASSERT_THAT(ptr1, Pointer(raw_ptr1));
  ASSERT_THAT(ptr2, Pointer(raw_ptr1));
  ptr2 = ptr1;
  ASSERT_THAT(ptr1, Pointer(raw_ptr1));
  ASSERT_THAT(ptr2, Pointer(raw_ptr1));
}

TEST(RefcountPtr, CopyOperatorNullptr) {
  auto ptr1 = RefcountedObjectPtr();
  auto ptr2 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  ptr2 = ptr1;
  ASSERT_THAT(ptr1, IsNull());
  ASSERT_THAT(ptr2, IsNull());
  ptr2 = ptr1;
  ASSERT_THAT(ptr1, IsNull());
  ASSERT_THAT(ptr2, IsNull());
}

TEST(RefcountPtr, MoveOperator) {
  auto unique_ptr1 = std::make_unique<RefcountedObject>();
  auto* raw_ptr1 = unique_ptr1.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr1));
  auto ptr2 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  ptr2 = std::move(ptr1);
  ASSERT_THAT(ptr2, Pointer(raw_ptr1));
  ptr1 = std::move(ptr2);
  ASSERT_THAT(ptr1, Pointer(raw_ptr1));
}

TEST(RefcountPtr, MoveOperatorNullptr) {
  auto ptr1 = RefcountedObjectPtr();
  auto ptr2 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  ptr2 = std::move(ptr1);
  ASSERT_THAT(ptr2, IsNull());
  ptr1 = std::move(ptr2);
  ASSERT_THAT(ptr1, IsNull());
}

TEST(RefcountPtr, ConvertingCopyOperator) {
  struct Derived : RefcountedObject {};
  // Copy-assigns RefcountPtr<const Base> from RefcountPtr<Derived>.
  auto derived = RefcountPtr<Derived>::Make();
  auto base = RefcountPtr<const RefcountedObject>::Make();
  base = derived;
  EXPECT_THAT(base, Pointer(derived.get()));
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
}

TEST(RefcountPtr, ConvertingMoveOperator) {
  struct Derived : RefcountedObject {};
  // Move-assigns RefcountPtr<const Base> from RefcountPtr<Derived>.
  auto derived = RefcountPtr<Derived>::Make();
  auto* raw_ptr = derived.get();
  auto base = RefcountPtr<const RefcountedObject>::Make();
  base = std::move(derived);
  EXPECT_THAT(derived, IsNull());  // NOLINT(bugprone-use-after-move)
  EXPECT_THAT(base, Pointer(raw_ptr));
  EXPECT_EQ(RefcountedObject::instance_counter, 1);
}

TEST(RefcountPtr, DisallowedConversions) {
  struct Derived : RefcountedObject {};
  struct PrivateDerived : private RefcountedObject {};
  struct Unrelated : RefcountedBase {};
  // Disallows parent-to-child, private inheritance, const-to-mutable, and
  // unrelated types for both construction and assignment.
  EXPECT_FALSE((std::is_convertible_v<RefcountPtr<RefcountedObject>,
                                      RefcountPtr<Derived>>));
  EXPECT_FALSE((std::is_convertible_v<RefcountPtr<PrivateDerived>,
                                      RefcountPtr<RefcountedObject>>));
  EXPECT_FALSE((std::is_convertible_v<RefcountPtr<const RefcountedObject>,
                                      RefcountPtr<RefcountedObject>>));
  EXPECT_FALSE((std::is_convertible_v<RefcountPtr<Unrelated>,
                                      RefcountPtr<RefcountedObject>>));
  EXPECT_FALSE((std::is_assignable_v<RefcountPtr<Derived>&,
                                     RefcountPtr<RefcountedObject>>));
  EXPECT_FALSE((std::is_assignable_v<RefcountPtr<RefcountedObject>&,
                                     RefcountPtr<PrivateDerived>>));
  EXPECT_FALSE((std::is_assignable_v<RefcountPtr<RefcountedObject>&,
                                     RefcountPtr<const RefcountedObject>>));
  EXPECT_FALSE((std::is_assignable_v<RefcountPtr<RefcountedObject>&,
                                     RefcountPtr<Unrelated>>));
}

TEST(RefcountPtr, DynamicPointerCast) {
  struct Base : RefcountedBase {
    virtual ~Base() = default;
  };
  struct Derived : Base {};
  struct FinalDerived final : Base {};
  struct VirtualFinalDerived final : virtual Base {};
  struct OtherDerived final : Base {};

  // Non-final derived class (uses dynamic_cast): copy and move overloads.
  {
    RefcountPtr<const Base> base = RefcountPtr<Derived>::Make();
    auto* raw_ptr = base.get();
    RefcountPtr<const Derived> derived =
        dynamic_pointer_cast<const Derived>(base);
    EXPECT_THAT(derived, Pointer(raw_ptr));
    EXPECT_THAT(base, Pointer(raw_ptr));
    EXPECT_THAT(dynamic_pointer_cast<const OtherDerived>(base), IsNull());
    EXPECT_THAT(dynamic_pointer_cast<const Derived>(RefcountPtr<const Base>()),
                IsNull());

    EXPECT_THAT(dynamic_pointer_cast<const OtherDerived>(std::move(base)),
                IsNull());
    EXPECT_THAT(base, Pointer(raw_ptr));  // NOLINT(bugprone-use-after-move)
    RefcountPtr<const Derived> moved_derived =
        dynamic_pointer_cast<const Derived>(std::move(base));
    EXPECT_THAT(base, IsNull());  // NOLINT(bugprone-use-after-move)
    EXPECT_THAT(moved_derived, Pointer(raw_ptr));
  }

  // Final derived class (uses fast_dynamic_downcast_final): copy and move.
  {
    RefcountPtr<const Base> base = RefcountPtr<FinalDerived>::Make();
    auto* raw_ptr = base.get();
    RefcountPtr<const FinalDerived> derived =
        dynamic_pointer_cast<const FinalDerived>(base);
    EXPECT_THAT(derived, Pointer(raw_ptr));
    EXPECT_THAT(base, Pointer(raw_ptr));
    EXPECT_THAT(dynamic_pointer_cast<const OtherDerived>(base), IsNull());
    EXPECT_THAT(
        dynamic_pointer_cast<const FinalDerived>(RefcountPtr<const Base>()),
        IsNull());

    EXPECT_THAT(dynamic_pointer_cast<const OtherDerived>(std::move(base)),
                IsNull());
    EXPECT_THAT(base, Pointer(raw_ptr));  // NOLINT(bugprone-use-after-move)
    RefcountPtr<const FinalDerived> moved_derived =
        dynamic_pointer_cast<const FinalDerived>(std::move(base));
    EXPECT_THAT(base, IsNull());  // NOLINT(bugprone-use-after-move)
    EXPECT_THAT(moved_derived, Pointer(raw_ptr));
  }

  // Final derived class with virtual inheritance (falls back to dynamic_cast).
  {
    RefcountPtr<const Base> base = RefcountPtr<VirtualFinalDerived>::Make();
    auto* raw_ptr = base.get();
    RefcountPtr<const VirtualFinalDerived> derived =
        dynamic_pointer_cast<const VirtualFinalDerived>(base);
    EXPECT_NE(derived, nullptr);
    EXPECT_THAT(base, Pointer(raw_ptr));
    RefcountPtr<const VirtualFinalDerived> moved_derived =
        dynamic_pointer_cast<const VirtualFinalDerived>(std::move(base));
    EXPECT_THAT(base, IsNull());  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(moved_derived, derived);
  }

  // Upcasting from derived to base and adding const: copy and move.
  {
    auto derived = RefcountPtr<Derived>::Make();
    auto* raw_ptr = derived.get();
    RefcountPtr<const Derived> const_derived =
        dynamic_pointer_cast<const Derived>(derived);
    EXPECT_THAT(const_derived, Pointer(raw_ptr));
    RefcountPtr<const Base> base = dynamic_pointer_cast<const Base>(derived);
    EXPECT_THAT(base, Pointer(raw_ptr));
    EXPECT_THAT(derived, Pointer(raw_ptr));
    EXPECT_THAT(dynamic_pointer_cast<const Base>(RefcountPtr<Derived>()),
                IsNull());

    RefcountPtr<const Base> moved_base =
        dynamic_pointer_cast<const Base>(std::move(derived));
    EXPECT_THAT(derived, IsNull());  // NOLINT(bugprone-use-after-move)
    EXPECT_THAT(moved_base, Pointer(raw_ptr));
  }
}

TEST(RefcountPtr, Reset) {
  auto ptr = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  ptr.reset();
  ASSERT_THAT(ptr, IsNull());
  ptr.reset();
  ASSERT_THAT(ptr, IsNull());
}

TEST(RefcountPtr, Compare) {
  auto ptr1 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  {
    // nullptr comparison.
    auto ptr2 = RefcountedObjectPtr();
    ASSERT_FALSE((ptr1 == nullptr));
    ASSERT_TRUE((ptr1 != nullptr));
    ASSERT_TRUE((ptr2 == nullptr));
    ASSERT_FALSE((ptr2 != nullptr));
  }
  {
    // RefcountPtr comparison.
    auto ptr1_copy = ptr1;
    auto ptr2 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
    // Equal ptrs.
    EXPECT_TRUE(ptr1 == ptr1);
    EXPECT_TRUE(ptr2 == ptr2);
    EXPECT_TRUE(ptr1 == ptr1_copy);
    EXPECT_FALSE(ptr1 != ptr1);
    EXPECT_FALSE(ptr2 != ptr2);
    EXPECT_FALSE(ptr1 != ptr1_copy);
    // Not equal ptrs.
    EXPECT_FALSE(ptr1 == ptr2);
    EXPECT_TRUE(ptr1 != ptr2);
  }
}

TEST(RefcountPtr, Swap) {
  using std::swap;
  auto unique_ptr1 = std::make_unique<RefcountedObject>();
  auto unique_ptr2 = std::make_unique<RefcountedObject>();
  auto* raw_ptr1 = unique_ptr1.get();
  auto* raw_ptr2 = unique_ptr2.get();
  auto ptr1 = RefcountedObjectPtr::Own(std::move(unique_ptr1));
  auto ptr2 = RefcountedObjectPtr::Own(std::move(unique_ptr2));
  swap(ptr1, ptr2);
  ASSERT_THAT(ptr1, Pointer(raw_ptr2));
  ASSERT_THAT(ptr2, Pointer(raw_ptr1));
  swap(ptr1, ptr1);
  ASSERT_THAT(ptr1, Pointer(raw_ptr2));
  ASSERT_THAT(ptr2, Pointer(raw_ptr1));
}

TEST(RefcountPtr, Get) {
  auto unique_ptr = std::make_unique<RefcountedObject>();
  auto* raw_ptr = unique_ptr.get();
  auto ptr = RefcountedObjectPtr::Own(std::move(unique_ptr));
  ASSERT_EQ(ptr.get(), raw_ptr);
}

TEST(RefcountPtr, Dereference) {
  auto ptr = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  (*ptr).value = 1;
  ASSERT_EQ(ptr->value, 1);
  ptr->value = 2;
  ASSERT_EQ((*ptr).value, 2);
}

TEST(RefcountPtr, OStream) {
  auto ptr = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  std::ostringstream actual;
  std::ostringstream expected;
  actual << ptr;
  expected << ptr.get();
  ASSERT_EQ(actual.str(), expected.str());
}

TEST(RefcountPtr, Checks) {
  auto ptr1 = RefcountedObjectPtr::Own(std::make_unique<RefcountedObject>());
  auto ptr2 = RefcountedObjectPtr();
  CHECK_NE(ptr1, nullptr);
  CHECK_EQ(ptr2, nullptr);
  DCHECK_NE(ptr1, nullptr);
  DCHECK_EQ(ptr2, nullptr);
}

// NOTE: Regression test.
TEST(RefcountPtr, SelfReferencingCopyAssignment) {
  struct SelfReferencingObject;
  using SelfReferencingObjectPtr = RefcountPtr<SelfReferencingObject>;
  struct SelfReferencingObject : public RefcountedBase {
    SelfReferencingObjectPtr parent = nullptr;
    ~SelfReferencingObject() noexcept = default;
  };
  auto ptr = SelfReferencingObjectPtr::Make();
  ptr->parent = SelfReferencingObjectPtr::Make();
  ptr = ptr->parent;
}

// NOTE: Regression test.
TEST(RefcountPtr, SelfReferencingChain) {
  struct SelfReferencingObject;
  using SelfReferencingObjectPtr = RefcountPtr<SelfReferencingObject>;
  struct SelfReferencingObject : public RefcountedBase {
    SelfReferencingObjectPtr parent = nullptr;
    ~SelfReferencingObject() noexcept {
      thread_local bool is_cleanup_ongoing = false;
      thread_local SelfReferencingObjectPtr to_destruct;

      // When `this` is `ptr1->parent`, this causes its destructor to be called
      // in the move assignment, which previously decremented the counter and
      // called into this destructor again during deletion without setting the
      // internal ptr to `nullptr`. This caused decrements to be applied again,
      // which in turn caused an underflow.
      to_destruct = std::move(parent);
      if (is_cleanup_ongoing) {
        return;
      }

      is_cleanup_ongoing = true;
      absl::Cleanup reset_flag = [&] { is_cleanup_ongoing = false; };
      while (to_destruct != nullptr) {
        to_destruct.reset();
      }
    }
  };
  auto ptr1 = SelfReferencingObjectPtr::Make();
  ptr1->parent = SelfReferencingObjectPtr::Make();
  ptr1->parent->parent = SelfReferencingObjectPtr::Make();
}

}  // namespace
}  // namespace arolla
