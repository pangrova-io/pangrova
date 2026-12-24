// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/GeneratedAnnConsumption.h"

#include <gtest/gtest.h>

#include <string>

namespace pangrova::artifact {
namespace {
const std::string kBinding(32, 'b');
const std::array<float, 2> kFirst{1.0F, -0.0F};
const std::array<float, 2> kSecond{3.0F, 2.0F};

TEST(GeneratedAnnConsumptionTest, SamePhysicalPositionsAndFloatBitsSealTheExactCohort) {
  GeneratedAnnConsumption witness(2 * GeneratedAnnConsumption::kPendingRowCharge);
  witness.configure("object", kBinding, 2, 2);
  witness.observe(11, kFirst, true);
  witness.observe(34, kSecond, true);
  witness.consume(34, kSecond);
  witness.consume(11, kFirst);
  const auto sealed = witness.seal(2);
  EXPECT_NE(sealed, GeneratedAnnConsumption::Digest{});
  EXPECT_THROW(witness.seal(2), std::runtime_error);
}

TEST(GeneratedAnnConsumptionTest, RejectsWrongBitsWrongLocatorAndIncompleteCoverage) {
  GeneratedAnnConsumption witness(2 * GeneratedAnnConsumption::kPendingRowCharge);
  witness.configure("object", kBinding, 2, 2);
  witness.observe(11, kFirst, true);
  EXPECT_THROW(witness.observe(11, kFirst, true), std::runtime_error);
  EXPECT_THROW(witness.consume(12, kFirst), std::runtime_error);
  EXPECT_THROW(witness.consume(11, (std::array<float, 2>{1.0F, +0.0F})), std::runtime_error);
  witness.consume(11, kFirst);
  EXPECT_THROW(witness.seal(1), std::runtime_error);
  EXPECT_THROW(witness.observe(34, kSecond, false), std::runtime_error);
  witness.observe(34, kSecond, true);
  EXPECT_THROW(witness.seal(2), std::runtime_error);
  witness.consume(34, kSecond);
  EXPECT_THROW(witness.seal(1), std::runtime_error);
  EXPECT_NO_THROW(witness.seal(2));
}

TEST(GeneratedAnnConsumptionTest, BoundedReadAheadAndMissingPublicationFailClosed) {
  EXPECT_THROW(GeneratedAnnConsumption(1), std::runtime_error);
  GeneratedAnnConsumption witness(GeneratedAnnConsumption::kPendingRowCharge);
  EXPECT_THROW(witness.seal(1), std::runtime_error);
  EXPECT_THROW(witness.configure("object", "unbound", 2, 2), std::runtime_error);
  witness.configure("object", kBinding, 2, 2);
  EXPECT_THROW(witness.configure("object", kBinding, 2, 2), std::runtime_error);
  witness.observe(11, kFirst, true);
  EXPECT_THROW(witness.observe(34, kSecond, true), std::runtime_error);
  witness.consume(11, kFirst);
  witness.observe(34, kSecond, true);
  witness.consume(34, kSecond);
  EXPECT_NO_THROW(witness.seal(2));
}
}  // namespace
}  // namespace pangrova::artifact
