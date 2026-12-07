import { nightTrainingHistorySchema } from "./night-training";
import { nightBaselineSchema } from "./night-products";
import { nightUserContextSchema, nightUserContextViewSchema, addNightContextOutputSchema, nightContextHistoryOutputSchema } from "./night-user-context";
import { nightSignalsSchema, nightSignalsHistorySchema } from "./night-signals";
import { dispatchStatusSchema } from "./dispatch-status";
import { z } from "zod";
import { trainingContextSchema } from "./training-context";
import { recordedRunningMeasurementsSchema } from "./recorded-running-segments";
import { detailClock, hrvReadingSchema, hrvSummarySchema, hrvTimeProvenanceFields,
  sleepDetailSummarySchema, sleepDetailScoreSchema, sleepDetailStageSchema,
  strengthSessionSchema, enduranceSessionSchema } from "./detail-projection";
import { trainingHistorySchema } from "./training-history";
import { refreshReportSchema } from "./refresh-report";
import { latestActivityReportSchema } from "./latest-activity-report";
import { activityStatusCheckSchema, freshResultSchema, freshnessSchema, requestIdSchema } from "./fresh-data";
import { syncStatusSchema, latencySchema, latestNightReportSchema, pipelineDiagnosticsSchema } from "./sync-status";

const nullableNumber = z.number().finite().nullable();
const nullableString = z.string().nullable();
const nullableBoolean = z.boolean().nullable();
const nullableTimestamp = z.union([z.string(), z.number().finite()]).nullable();
const openObject = z.record(z.string(), z.unknown());
const currentContextViewSchema = z.object({
  schema_version: z.literal(1),
  context_status: z.enum(["available", "not_stored", "unavailable"]),
  context_revision: nullableString, context_updated_at: nullableString,
  resolved_at: z.iso.datetime(),
});

const activitySummary = z.object({
  id: z.string(),
  date: nullableString,
  date_source: z.enum(["garmin_local", "utc_fallback", "unknown"]).optional(),
  name: z.string(),
  type: z.string(),
  distance_km: nullableNumber,
  moving_time: nullableString,
  pace: nullableString,
  avg_hr: nullableNumber,
  elevation_gain_m: nullableNumber,
});

const coachInputResponseSchema = z.object({
  available: z.boolean(), activity_id: z.string().optional(), activity: activitySummary.optional(),
  analysis: openObject.optional(), user_context: openObject.nullable().optional(),
  ground_contact_sides: openObject.nullable().optional(),
  view: z.object({
    schema_version: z.literal(1), analysis_id: z.string().optional(), analyzer_version: z.string().optional(),
    context_status: z.enum(["available", "not_stored", "unavailable"]),
    context_revision: nullableString, context_updated_at: nullableString,
    resolved_at: z.iso.datetime(),
    interpretation: openObject.optional(),
  }).optional(),
  presentation: z.object({
    version: z.literal("1.0.0"), format: z.literal("coach_text"),
    source_analysis_id: z.string(), source_analyzer_version: z.string(),
    scope: z.literal("selected_fields"), text: z.string(), full_data_hint: z.literal("format=full"),
  }).optional(),
  message: z.string(),
});

const activityStats = z.object({
  activities: z.number().int().nonnegative(),
  filter_warning: z.string().optional(),
  total_distance_km: nullableNumber,
  total_moving_time: nullableString,
  total_elevation_gain_m: nullableNumber,
  total_calories: nullableNumber,
  avg_hr: nullableNumber,
});

const healthDay = z.object({
  date: z.string(),
  sleep_hours: nullableNumber,
  deep_sleep_hours: nullableNumber,
  light_sleep_hours: nullableNumber,
  rem_sleep_hours: nullableNumber,
  awake_hours: nullableNumber,
  sleep_score: nullableNumber,
  hrv_last_night_avg_ms: nullableNumber,
  hrv_weekly_avg_ms: nullableNumber,
  hrv_status: nullableString,
  resting_hr: nullableNumber,
  min_hr: nullableNumber,
  max_hr: nullableNumber,
  avg_hr: nullableNumber,
  body_battery_high: nullableNumber,
  body_battery_low: nullableNumber,
  body_battery_charged: nullableNumber,
  body_battery_drained: nullableNumber,
  avg_stress: nullableNumber,
  max_stress: nullableNumber,
  stress_hours: nullableNumber,
  steps: nullableNumber,
  avg_respiration_brpm: nullableNumber,
  low_respiration_brpm: nullableNumber,
  high_respiration_brpm: nullableNumber,
  weight_kg: nullableNumber,
});

const healthMetric = z.object({
  days: z.number().int().nonnegative(),
  average: z.number().finite(),
  minimum: z.number().finite(),
  maximum: z.number().finite(),
}).nullable();

const healthStats = z.object({
  days: z.number().int().nonnegative(),
  sleep_hours: healthMetric,
  sleep_score: healthMetric,
  hrv_last_night_avg_ms: healthMetric,
  resting_hr: healthMetric,
  avg_hr: healthMetric,
  body_battery_high: healthMetric,
  body_battery_low: healthMetric,
  avg_stress: healthMetric,
  steps: healthMetric,
  avg_respiration_brpm: healthMetric,
  weight_kg: healthMetric,
});

const refreshRun = z.object({
  id: z.number().int().nonnegative(),
  status: z.string(),
  conclusion: nullableString,
  event: nullableString,
  created_at: z.string(),
  updated_at: nullableString,
  html_url: z.string(),
  run_started_at: z.string().nullable().optional(),
});

const sleepSummary = z.object({
  sleep_seconds: nullableNumber,
  deep_sleep_seconds: nullableNumber,
  light_sleep_seconds: nullableNumber,
  rem_sleep_seconds: nullableNumber,
  awake_sleep_seconds: nullableNumber,
  unmeasurable_sleep_seconds: nullableNumber,
  nap_seconds: nullableNumber,
  sleep_score: nullableNumber,
  average_spo2_percent: nullableNumber,
  lowest_spo2_percent: nullableNumber,
  average_respiration_brpm: nullableNumber,
  lowest_respiration_brpm: nullableNumber,
  highest_respiration_brpm: nullableNumber,
  average_sleep_stress: nullableNumber,
});

const sleepScore = z.object({
  value: nullableNumber,
  qualifier: nullableString,
});

const sleepStage = z.object({
  start_gmt: nullableTimestamp,
  end_gmt: nullableTimestamp,
  stage: z.union([z.string(), z.number().finite()]).nullable(),
});

const nightContextFields = {
  user_context: nightUserContextSchema.nullable().optional(),
  user_context_resources: z.object({ r2_get_attempts: z.number().int().nonnegative(), r2_list_attempts: z.number().int().nonnegative() }).optional(),
  view: nightUserContextViewSchema.optional(),
  wake_date: z.string(),
  night_of: nullableString,
  sleep_start_local: nullableString,
  sleep_end_local: nullableString,
  sleep_midpoint_local: nullableString,
  sleep_start_date_local: nullableString,
  sleep_end_date_local: nullableString,
  sleep_start_weekday_local: nullableString,
  sleep_end_weekday_local: nullableString,
  timezone: nullableString,
  local_time_source: z.enum(["garmin_local", "configured_timezone", "actual_night_timezone", "unavailable"]),
  actual_night_timezone: nullableString,
  configured_timezone: nullableString,
  configured_projection: z.object({
    timezone: z.string(), night_of: nullableString,
    sleep_start_local: nullableString, sleep_end_local: nullableString,
    sleep_midpoint_local: nullableString,
  }).nullable(),
  source_time: z.object({
    sleep_start_gmt: nullableTimestamp, sleep_end_gmt: nullableTimestamp,
    sleep_start_garmin_local: nullableTimestamp, sleep_end_garmin_local: nullableTimestamp,
  }),
  night_context_source_time: z.object({
    sleep_start_gmt: nullableTimestamp, sleep_end_gmt: nullableTimestamp,
    sleep_start_garmin_local: nullableTimestamp, sleep_end_garmin_local: nullableTimestamp,
  }).optional(),
  time_quality_flags: z.array(z.string()),
};
const nightContextSchema = z.object(nightContextFields);
const healthDayWithNightContext = healthDay.extend({
  user_context: nightUserContextSchema.nullable().optional(),
  view: nightUserContextViewSchema.optional(),
  user_context_resolution: z.enum(["resolved", "not_requested_due_limit"]).optional(),
  sleep_night: nightContextSchema.nullable(),
  hrv_night: nightContextSchema.nullable(),
});

const historyStatus = z.enum(["available", "no_data", "not_stored", "invalid_schema"]);
const historyIndexState = z.enum([
  "indexed", "verified", "read_through", "confirmed_missing", "orphaned_index", "index_only",
]);
const historyMetric = z.object({
  days: z.number().int().nonnegative(),
  average: z.number().finite(),
  minimum: z.number().finite(),
  maximum: z.number().finite(),
  median: z.number().finite(),
}).nullable();
const historyStatusCounts = z.object({
  available: z.number().int().nonnegative(),
  no_data: z.number().int().nonnegative(),
  not_stored: z.number().int().nonnegative(),
  invalid_schema: z.number().int().nonnegative(),
});
const hrvHistoryDay = z.object({
  ...nightContextFields,
  night_context_stream: z.enum(["hrv", "sleep"]).nullable(),
  date: z.string(),
  status: historyStatus,
  index_state: historyIndexState.optional(),
  detailed_readings_available: z.boolean().optional(),
  sleep_start_gmt: z.unknown().optional(),
  sleep_end_gmt: z.unknown().optional(),
  garmin: z.object({
    last_night_avg_ms: nullableNumber,
    last_night_5_min_high_ms: nullableNumber,
    weekly_avg_ms: nullableNumber,
    status: nullableString,
    baseline_low_ms: nullableNumber,
    baseline_high_ms: nullableNumber,
  }).optional(),
  derived: z.object({
    valid_reading_count: z.number().int().nonnegative(),
    minimum_ms: nullableNumber,
    maximum_ms: nullableNumber,
    mean_ms: nullableNumber,
    median_ms: nullableNumber,
    p10_ms: nullableNumber,
    p90_ms: nullableNumber,
    first_half_mean_ms: nullableNumber,
    second_half_mean_ms: nullableNumber,
    second_minus_first_ms: nullableNumber,
    slope_ms_per_hour: nullableNumber,
  }).optional(),
  readings: z.array(z.object({
    timestamp: z.unknown(),
    hrv_ms: z.unknown(),
    ...hrvTimeProvenanceFields,
  })).optional(),
});
const hrvHistoryWeek = z.object({
  period_start: z.string(),
  period_end: z.string(),
  days_requested: z.number().int().positive(),
  status_counts: historyStatusCounts,
  garmin_statuses: z.record(z.string(), z.number().int().nonnegative()),
  last_night_avg_ms: historyMetric,
  last_night_5_min_high_ms: historyMetric,
  weekly_avg_ms: historyMetric,
  reading_mean_ms: historyMetric,
  second_minus_first_ms: historyMetric,
  slope_ms_per_hour: historyMetric,
});
const sleepHistoryDay = z.object({
  ...nightContextFields,
  date: z.string(),
  status: historyStatus,
  index_state: historyIndexState.optional(),
  sleep_start_gmt: nullableTimestamp.optional(),
  sleep_end_gmt: nullableTimestamp.optional(),
  confirmed: nullableBoolean.optional(),
  summary: sleepSummary.optional(),
  score_breakdown: z.record(z.string(), sleepScore).optional(),
  stage_count: z.number().int().nonnegative().optional(),
  stages: z.array(sleepStage).optional(),
});
const sleepHistoryWeek = z.object({
  period_start: z.string(),
  period_end: z.string(),
  days_requested: z.number().int().positive(),
  status_counts: historyStatusCounts,
  sleep_seconds: historyMetric,
  sleep_score: historyMetric,
  average_spo2_percent: historyMetric,
  lowest_spo2_percent: historyMetric,
  average_respiration_brpm: historyMetric,
  average_sleep_stress: historyMetric,
  stage_totals_seconds: z.object({
    deep: z.number().finite(),
    light: z.number().finite(),
    rem: z.number().finite(),
    awake: z.number().finite(),
  }),
  stage_percent_of_sleep: z.object({
    deep: nullableNumber,
    light: nullableNumber,
    rem: nullableNumber,
  }),
});
const nightOfWeekdaySummary = z.object({
  weekday: z.enum(["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]),
  nights: z.number().int().nonnegative(),
  sleep_seconds: historyMetric,
  sleep_score: historyMetric,
  midpoint_nights: z.number().int().nonnegative(),
  mean_sleep_midpoint_clock_local: nullableString,
});

const historyBase = {
  start_date: z.string(),
  end_date: z.string(),
  timezone: nullableString,
  granularity: z.enum(["daily", "weekly"]),
  detail_level: z.enum(["summary", "full"]),
  days_requested: z.number().int().positive(),
  available_days: z.number().int().nonnegative(),
  no_data_dates: z.array(z.string()),
  not_stored_dates: z.array(z.string()),
  invalid_dates: z.array(z.string()),
  source_objects_read: z.number().int().nonnegative(),
  index_consistency: z.object({
    mode: z.enum(["all_requested_days", "recent_7_days"]),
    checked_dates: z.number().int().nonnegative(),
    index_only_dates: z.number().int().nonnegative(),
    stale_dates: z.array(z.string()),
    orphaned_index_dates: z.array(z.string()),
    confirmed_missing_dates: z.array(z.string()),
    source_prefixes_scanned: z.number().int().nonnegative(),
    invalid_index_objects: z.array(z.string()),
  }),
};

const bodyMeasurement = z.object({
  timestamp_gmt: nullableTimestamp,
  timestamp_local: nullableTimestamp,
  weight_kg: nullableNumber,
  bmi: nullableNumber,
  body_fat_percent: nullableNumber,
  body_water_percent: nullableNumber,
  muscle_mass_kg: nullableNumber,
  bone_mass_kg: nullableNumber,
  visceral_fat_rating: nullableNumber,
  metabolic_age: nullableNumber,
  physique_rating: nullableNumber,
  basal_metabolic_rate_kcal: nullableNumber,
  source_type: nullableString,
  measurement_id: z.union([z.string(), z.number().finite()]).nullable(),
  is_daily_average: z.boolean(),
});

export const outputSchemas = {
  night_training_history: nightTrainingHistorySchema,
  night_baseline: nightBaselineSchema,
  add_night_context: addNightContextOutputSchema,
  night_context_history: nightContextHistoryOutputSchema,
  night_signals: nightSignalsSchema,
  night_signals_history: nightSignalsHistorySchema,
  training_history: trainingHistorySchema,
  data_status: z.object({
    connected: z.boolean(),
    count: z.number().int().nonnegative(),
    earliest: nullableString,
    latest: nullableString,
    by_source: z.record(z.string(), z.number().int().nonnegative()),
    storage: z.enum(["r2", "none"]),
  }),
  list_activities: z.object({
    matched: z.number().int().nonnegative(),
    showing: z.number().int().nonnegative(),
    filter_warning: z.string().optional(),
    activities: z.array(activitySummary),
  }),
  activity_stats: z.object({
    overall: activityStats,
  }).catchall(z.record(z.string(), activityStats)),
  personal_bests: z.object({
    longest_distance: activitySummary.nullable(),
    longest_moving_time: activitySummary.nullable(),
    most_elevation_gain: activitySummary.nullable(),
    fastest_avg_pace: activitySummary.nullable(),
  }),
  list_sport_types: z.object({}).catchall(z.number().int().nonnegative()),
  search_activities: z.object({
    matched: z.number().int().nonnegative(),
    activities: z.array(activitySummary),
  }),
  health_status: z.object({
    connected: z.boolean(),
    days: z.number().int().nonnegative(),
    earliest: nullableString,
    latest: nullableString,
    storage: z.enum(["r2", "none"]),
    note: z.string(),
  }),
  daily_health: z.object({
    user_context_limited: z.boolean().optional(),
    user_context_scope: z.literal("recent_31_returned_wake_dates").optional(),
    matched: z.number().int().nonnegative(),
    showing: z.number().int().nonnegative(),
    timezone: nullableString,
    weight_kg_semantics: z.literal("garmin_daily_latest_or_summary_fallback"),
    night_context_limited: z.boolean(),
    night_context_unavailable: z.boolean(),
    days: z.array(healthDayWithNightContext),
  }),
  health_trends: z.object({
    overall: healthStats,
  }).catchall(z.record(z.string(), healthStats)),
  hrv_curve: z.object({
    available: z.boolean(),
    date: z.string(),
    message: z.string().optional(),
    ...Object.fromEntries(Object.entries(nightContextFields).map(([key, schema]) => [key, schema.optional()])),
    sleep_start_gmt: detailClock.optional(),
    sleep_end_gmt: detailClock.optional(),
    summary: hrvSummarySchema.optional(),
    reading_count: z.number().int().nonnegative().optional(),
    readings: z.array(hrvReadingSchema).optional(),
  }),
  hrv_history: z.object({
    user_context_scope: z.enum(["daily_rows", "not_resolved_for_weekly"]).optional(),
    ...historyBase,
    days: z.array(hrvHistoryDay),
    weeks: z.array(hrvHistoryWeek),
  }),
  sleep_detail: z.object({
    available: z.boolean(),
    date: z.string(),
    message: z.string().optional(),
    ...Object.fromEntries(Object.entries(nightContextFields).map(([key, schema]) => [key, schema.optional()])),
    sleep_start_gmt: nullableTimestamp.optional(),
    sleep_end_gmt: nullableTimestamp.optional(),
    confirmed: nullableBoolean.optional(),
    summary: sleepDetailSummarySchema.optional(),
    score_breakdown: z.record(z.string(), sleepDetailScoreSchema).optional(),
    stage_count: z.number().int().nonnegative().optional(),
    stages: z.array(sleepDetailStageSchema).optional(),
  }),
  sleep_history: z.object({
    user_context_scope: z.enum(["daily_rows", "not_resolved_for_weekly"]).optional(),
    ...historyBase,
    days: z.array(sleepHistoryDay),
    weeks: z.array(sleepHistoryWeek),
    by_night_of_weekday: z.array(nightOfWeekdaySummary),
    nights_without_local_start: z.number().int().nonnegative(),
    weekend_midpoint_shift_minutes: nullableNumber,
  }),
  body_composition: z.object({
    available: z.boolean(),
    date: z.string(),
    message: z.string().optional(),
    measurement_count: z.number().int().nonnegative().optional(),
    measurements: z.array(bodyMeasurement).optional(),
  }),
  weight_history: z.object({
    start_date: z.string(),
    end_date: z.string(),
    timezone: nullableString,
    morning_start: z.string(),
    morning_end: z.string(),
    requested_days: z.number().int().nonnegative(),
    selected_days: z.number().int().nonnegative(),
    source_objects_read: z.number().int().nonnegative(),
    source_list_operations: z.number().int().nonnegative(),
    days: z.array(z.object({
      date: z.string(),
      status: z.enum(["selected", "not_stored", "invalid_schema", "no_actual_weight",
        "no_usable_local_time", "no_morning_measurement"]),
      measurement_count: z.number().int().nonnegative(),
      actual_weight_count: z.number().int().nonnegative(),
      daily_average_count: z.number().int().nonnegative(),
      timed_actual_count: z.number().int().nonnegative(),
      outside_requested_date_count: z.number().int().nonnegative(),
      morning_candidate_count: z.number().int().nonnegative(),
      minimum_kg: nullableNumber,
      maximum_kg: nullableNumber,
      intraday_range_kg: nullableNumber,
      selected: z.object({
        weight_kg: z.number().finite().positive(),
        timestamp_local: z.string(),
        local_time_source: z.enum(["garmin_local", "configured_timezone"]),
        timezone: nullableString,
        measurement_id: z.union([z.string(), z.number().finite()]).nullable(),
        source_type: nullableString,
      }).nullable(),
    })),
  }),
  strength_session: z.object({
    available: z.boolean(),
    activity_id: z.string().optional(),
    activity: activitySummary.optional(),
    message: z.string().optional(),
    session: strengthSessionSchema.optional(),
    training_context: trainingContextSchema.optional(),
    user_context: openObject.nullable().optional(),
    view: currentContextViewSchema.optional(),
  }),
  endurance_session: z.object({
    available: z.boolean(),
    activity_id: z.string().optional(),
    activity: activitySummary.optional(),
    message: z.string().optional(),
    session: enduranceSessionSchema.optional(),
    training_context: trainingContextSchema.optional(),
    recorded_running_metrics: recordedRunningMeasurementsSchema.optional(),
    user_context: openObject.nullable().optional(),
    view: currentContextViewSchema.optional(),
  }),
  coach_profile: z.object({
    available: z.boolean(),
    selected_for_date: nullableString,
    profile: openObject.nullable(),
    profiles: z.array(openObject),
    message: z.string(),
  }),
  add_coach_profile: z.object({
    saved: z.boolean(),
    profile_id: z.string(),
    key: z.string(),
    profile: openObject,
    message: z.string(),
  }),
  add_activity_context: z.object({
    saved: z.boolean(),
    activity_id: z.string(),
    context_id: z.string(),
    key: z.string(),
    context: openObject,
    coach_input: coachInputResponseSchema.optional(),
    message: z.string(),
  }),
  coach_input: coachInputResponseSchema,
  refresh_today: z.object({
    dispatch_status: dispatchStatusSchema.optional(),
    pipeline_diagnostics: pipelineDiagnosticsSchema.nullable().optional(),
    sync_status: syncStatusSchema.optional(), latency: latencySchema.optional(),
    freshness: freshnessSchema.optional(), latest_night: latestNightReportSchema.optional(),
    latest_activity: latestActivityReportSchema.optional(),
    accepted: z.boolean(),
    reason: z.enum(["request_in_progress", "already_running", "recent_success"]).optional(),
    message: z.string(),
    retry_after_seconds: z.number().int().positive().optional(),
    run: refreshRun.nullable().optional(),
    terminal: z.boolean(),
    data_ready: z.boolean().describe("Legacy workflow-success flag; use sync_status.data_state to determine actual requested data readiness."),
    should_continue_polling: z.boolean(),
    poll_after_seconds: z.number().int().positive().optional(),
    activity_ready: z.boolean().nullable().optional(),
    activity_refresh: refreshReportSchema.optional(),
  }),
  sync_latest_activity: freshResultSchema.extend({
    latest_activity: latestActivityReportSchema.optional(),
    next_status_check: activityStatusCheckSchema.optional(),
  }),
  sync_latest_night: freshResultSchema,
  refresh_status: z.object({
    dispatch_status: dispatchStatusSchema.optional(),
    pipeline_diagnostics: pipelineDiagnosticsSchema.nullable().optional(),
    sync_status: syncStatusSchema.optional(), latency: latencySchema.optional(),
    latest_night: latestNightReportSchema.optional(),
    request_id: requestIdSchema.optional(),
    accepted: z.boolean().optional(),
    freshness: freshnessSchema.optional(),
    diagnostics: z.record(z.string(), z.number()).optional(),
    retry_after_seconds: z.number().int().positive().optional(),
    available: z.boolean(),
    message: z.string(),
    run: refreshRun.nullable().optional(),
    terminal: z.boolean(),
    data_ready: z.boolean().describe("Legacy workflow-success flag for run-only status; targeted request status uses canonical completeness and freshness. Use sync_status.data_state consistently."),
    should_continue_polling: z.boolean(),
    poll_after_seconds: z.number().int().positive().optional(),
    activity_ready: z.boolean().nullable().optional(),
    activity_refresh: refreshReportSchema.optional(),
    latest_activity: latestActivityReportSchema.optional(),
    next_status_check: activityStatusCheckSchema.optional(),
  }),
} as const;

export { structuredToolResult } from "./mcp-result";
