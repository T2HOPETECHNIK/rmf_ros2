#include "../phases/MockAdapterFixture.hpp"

#include <TaskManager.hpp>
#include <rmf_battery/agv/BatterySystem.hpp>
#include <rmf_battery/agv/SimpleMotionPowerSink.hpp>
#include <rmf_battery/agv/SimpleDevicePowerSink.hpp>
#include <rmf_utils/catch.hpp>

TEST_CASE("Idle robots at their charger recover low battery", "[charging]")
{
  double soc = 0.20;
  double target = 0.75;
  bool drain_battery = true;
  bool allow_idle = true;
  bool already_charging = false;
  bool at_charger = true;
  bool expect_charge = true;

  SECTION("Below the operating threshold") {}
  SECTION("At the operating threshold") { soc = 0.35; }
  SECTION("Empty battery at the charger") { soc = 0.0; }
  SECTION("Above the threshold") { soc = 0.36; expect_charge = false; }
  SECTION("Already at the target") { soc = target; expect_charge = false; }
  SECTION("Target below the threshold") { target = soc; expect_charge = false; }
  SECTION("Battery accounting disabled")
  {
    drain_battery = false;
    expect_charge = false;
  }
  SECTION("Idle behavior disabled")
  {
    allow_idle = false;
    expect_charge = false;
  }
  SECTION("A charging behavior is already active")
  {
    already_charging = true;
    expect_charge = false;
  }
  SECTION("Below threshold away from the charger")
  {
    at_charger = false;
    expect_charge = false;
  }

  using namespace rmf_battery::agv;
  rmf_fleet_adapter::phases::test::MockAdapterFixture fixture;
  const auto battery = std::make_shared<BatterySystem>(
    *BatterySystem::make(24.0, 40.0, 8.8));
  const auto motion = std::make_shared<SimpleMotionPowerSink>(
    *battery, *MechanicalSystem::make(70.0, 40.0, 0.22));
  const auto device = std::make_shared<SimpleDevicePowerSink>(
    *battery, *PowerSystem::make(20.0));
  REQUIRE(fixture.data->fleet->set_task_planner_params(
      battery, motion, device, device, 0.35, target, drain_battery));
  fixture.data->fleet->set_retreat_to_charger_interval(std::nullopt);
  const auto robot = fixture.add_robot();
  // Stop ROS timers; the adapter's independent Rx worker remains available.
  fixture.data->adapter->stop();

  // Observe both timer calls in one worker job, before queued work can start.
  // A duplicate charging request would have a later estimated finish time.
  using States = std::pair<rmf_task::State, rmf_task::State>;
  const auto states = robot.schedule_and_wait<States>([&]() -> States
    {
      const auto context = robot.context;
      context->current_battery_soc(soc);
      context->set_location({{context->now(), at_charger ? 0u : 1u, 0.0}});
      auto commission = context->copy_commission();
      commission.perform_idle_behavior(allow_idle);
      context->set_commission(commission);
      const auto charging_lock = already_charging ?
        context->be_charging() : std::shared_ptr<void>();
      const auto manager = context->task_manager();
      manager->retreat_to_charger();
      const auto first = manager->expected_finish_state();
      manager->retreat_to_charger();
      return {first, manager->expected_finish_state()};
    });

  CHECK(states.first.battery_soc().value() == Approx(expect_charge ? target : soc));
  CHECK(states.second.battery_soc().value() == Approx(expect_charge ? target : soc));
  if (expect_charge)
  {
    CHECK(states.first.waypoint().value() == 0);
    CHECK(states.first.time() == states.second.time());
  }
}
