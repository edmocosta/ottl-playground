package internal

import (
	"context"
	"encoding/json"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/routingconnector"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pipeline"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	routingConnectorRecordIndex = "$playground::$$record_index"
	routingConnectorAnyContext  = ""
)

var routingConnectorConfigExamples = []ConfigExample{
	{
		Name:   "Routing metrics by type",
		Config: "default_pipelines: [metrics/others]\ntable:\n  - context: metric\n    condition: type == METRIC_DATA_TYPE_SUM\n    pipelines: [metrics/sums]\n  - context: metric\n    condition: type == METRIC_DATA_TYPE_HISTOGRAM\n    pipelines: [metrics/histograms]",
		Signal: "metrics",
	},
	{
		Name:   "Routing data points",
		Config: "default_pipelines: [metrics/default]\ntable:\n  - context: datapoint\n    condition: value_double <= 5\n    pipelines: [metrics/low_datapoint_values]",
		Signal: "metrics",
	},
}

// NewRoutingConnectorExecutor creates an internal.Executor that runs [routingconnector].
func NewRoutingConnectorExecutor() Executor {
	return newRoutingConnectorExecutor()
}

type routingConnectorExecutor struct {
	id                 component.ID
	factory            connector.Factory
	settings           connector.Settings
	telemetrySettings  component.TelemetrySettings
	observedLogs       *ObservedLogs
	metadata           *Metadata
	logsUnmarshaler    plog.JSONUnmarshaler
	logsMarshaler      plog.JSONMarshaler
	tracesUnmarshaler  ptrace.JSONUnmarshaler
	tracesMarshaler    ptrace.JSONMarshaler
	metricsUnmarshaler pmetric.JSONUnmarshaler
	metricsMarshaler   pmetric.JSONMarshaler
}

func (r routingConnectorExecutor) ExecuteProfiles(_, _ string) (*Result, error) {
	panic("profiles are not supported by the routing connector")
}

func newRoutingConnectorExecutor() *routingConnectorExecutor {
	observedLogger, observedLogs := NewLogObserver(zap.DebugLevel, zap.NewDevelopmentEncoderConfig())
	logger, _ := zap.NewDevelopmentConfig().Build(zap.WrapCore(func(z zapcore.Core) zapcore.Core {
		return observedLogger
	}))

	telemetrySettings := componenttest.NewNopTelemetrySettings()
	telemetrySettings.Logger = logger

	factory := routingconnector.NewFactory()
	componentID := component.MustNewIDWithName(factory.Type().String(), "ottl_playground")
	settings := connector.Settings{
		ID:                componentID,
		TelemetrySettings: telemetrySettings,
	}

	metadata := newMetadata(
		ComponentTypeConnector,
		"routing_connector",
		"Routing",
		"github.com/open-telemetry/opentelemetry-collector-contrib/connector/routingconnector",
		"https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/connector/routingconnector",
		disableResultViews(ResultViewAnnotatedDiff),
		withConfigExamples(routingConnectorConfigExamples...),
		withOTTLSyntaxHighlightPatterns(OTTLGrammarCondition, []string{
			`^(routing(/.*)?\.)?table\.\*\.condition`,
		}),
		withOTTLSyntaxHighlightPatterns(OTTLGrammarStatement, []string{
			`^(routing(/.*)?\.)?table\.\*\.statement`,
		}),
	)

	return &routingConnectorExecutor{
		id:                componentID,
		factory:           factory,
		settings:          settings,
		telemetrySettings: telemetrySettings,
		observedLogs:      observedLogs,
		metadata:          metadata,
		logsUnmarshaler:   plog.JSONUnmarshaler{},
		logsMarshaler:     plog.JSONMarshaler{},
		tracesUnmarshaler: ptrace.JSONUnmarshaler{},
		tracesMarshaler:   ptrace.JSONMarshaler{},
	}
}

func newPipelineConsumerConfig[T any](config *routingconnector.Config, newConsumer func(*routingconnector.RoutingTableItem, pipeline.ID) (T, error)) (map[pipeline.ID]T, error) {
	var err error
	pipelinesConsumers := map[pipeline.ID]T{}
	for _, table := range config.Table {
		for _, pipelineId := range config.DefaultPipelines {
			pipelinesConsumers[pipelineId], err = newConsumer(&table, pipelineId)
			if err != nil {
				return nil, err
			}
		}
		for _, pipelineId := range table.Pipelines {
			pipelinesConsumers[pipelineId], err = newConsumer(&table, pipelineId)
			if err != nil {
				return nil, err
			}
		}
	}
	return pipelinesConsumers, err
}

func routedToPipelineAttribute(cfgName string) string {
	return "$playground." + cfgName + ".routed_to"
}

func convertToRawMap[T plog.Logs | pmetric.Metrics | ptrace.Traces](value T, marshaller func(T) ([]byte, error)) (map[string]any, error) {
	data, err := marshaller(value)
	if err != nil {
		return nil, err
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func executeRoutingConnectorOperation[T plog.Logs | pmetric.Metrics | ptrace.Traces, C any](
	r *routingConnectorExecutor,
	config string,
	input string,
	unmarshalData func([]byte) (T, error),
	marshalData func(T) ([]byte, error),
	consumeRecordAttributes func(string, T, func(idx int, attrs pcommon.Map)),
	newConsumer func(func(ctx context.Context, ld T) error, ...consumer.Option) (C, error),
	newRouter func(pipelinesConsumers map[pipeline.ID]C) C,
	newRouterConsumer func(ctx context.Context, set connector.Settings, cfg component.Config, next C) (C, error),
	copyData func(T) T,
	consumeData func(consumer C, input T) error,
	observedLogs *ObservedLogs,
) (*Result, error) {
	inputData, err := unmarshalData([]byte(input))
	if err != nil {
		return nil, err
	}
	cfgs, err := parseConfig[routingconnector.Config](r.id, config, func() *routingconnector.Config {
		return r.factory.CreateDefaultConfig().(*routingconnector.Config)
	})
	if err != nil {
		return nil, err
	}

	addedAttributes := map[string]struct{}{}
	jsonViewResult := map[string]map[string][]any{}
	result := &Result{}
	for _, cfg := range cfgs {
		if len(cfgs) > 1 {
			r.telemetrySettings.Logger.Sugar().Debugf("[playground] Running configuration: %s", cfg.Key)
		}
		if cfg.Key == "" {
			cfg.Key = r.factory.Type().String()
		}

		// Add temporary event index attribute to all context records
		for _, i := range cfg.Value.Table {
			if _, ok := addedAttributes[i.Context]; !ok {
				addedAttributes[i.Context] = struct{}{}
				consumeRecordAttributes(i.Context, inputData, func(idx int, attrs pcommon.Map) {
					attrs.PutInt(routingConnectorRecordIndex, int64(idx))
				})
			}
		}

		recordRoutedPipeline := map[string]map[int]map[string][]string{}
		jsonViewResult[cfg.Key] = map[string][]any{}
		pipelinesConsumers, err := newPipelineConsumerConfig(cfg.Value, func(table *routingconnector.RoutingTableItem, pipelineId pipeline.ID) (C, error) {
			return newConsumer(func(ctx context.Context, routedData T) error {
				raw, err := convertToRawMap(routedData, marshalData)
				if err != nil {
					return err
				}

				if _, ok := recordRoutedPipeline[table.Context]; !ok {
					recordRoutedPipeline[table.Context] = map[int]map[string][]string{}
				}

				consumeRecordAttributes(table.Context, routedData, func(_ int, attrs pcommon.Map) {
					if val, ok := attrs.Get(routingConnectorRecordIndex); ok {
						eventIndex := int(val.Int())
						if _, ok := recordRoutedPipeline[table.Context][eventIndex]; !ok {
							recordRoutedPipeline[table.Context][eventIndex] = map[string][]string{}
						}
						recordRoutedPipeline[table.Context][eventIndex][cfg.Key] = append(recordRoutedPipeline[table.Context][eventIndex][cfg.Key], pipelineId.String())
					}
				})

				jsonViewResult[cfg.Key][pipelineId.String()] = append(jsonViewResult[cfg.Key][pipelineId.String()], raw)
				return nil
			})
		})
		if err != nil {
			return nil, err
		}

		router := newRouter(pipelinesConsumers)
		ltl, err := newRouterConsumer(context.Background(), r.settings, cfg.Value, router)
		if err != nil {
			return nil, err
		}

		err = result.executeWithTimer(func() error { return consumeData(ltl, copyData(inputData)) })
		if err != nil {
			return nil, err
		}

		// Add $playground::<config>::routed_to attribute, so visual diff shows the
		// pipelines records were routed to.
		for ctx, ctxRecordRoutedPipeline := range recordRoutedPipeline {
			consumeRecordAttributes(ctx, inputData, func(idx int, attrs pcommon.Map) {
				if cfgPipelines, ok := ctxRecordRoutedPipeline[idx]; ok {
					for cn, pipelines := range cfgPipelines {
						s := attrs.PutEmptySlice(routedToPipelineAttribute(cn))
						for _, p := range pipelines {
							s.AppendEmpty().SetStr(p)
						}
					}
				}
			})
		}
	}

	// Remove routingConnectorRecordIndex from all log records
	consumeRecordAttributes(routingConnectorAnyContext, inputData, func(idx int, attrs pcommon.Map) {
		attrs.Remove(routingConnectorRecordIndex)
	})

	inputDataBytes, err := marshalData(inputData)
	if err != nil {
		return nil, err
	}
	jsonViewResultValue, err := json.Marshal(jsonViewResult)
	if err != nil {
		return nil, err
	}

	result.Value = string(inputDataBytes)
	jsonValueStr := string(jsonViewResultValue)
	result.JSON = &jsonValueStr
	result.Logs = observedLogs.TakeAllString()

	return result, nil
}

func (r routingConnectorExecutor) consumeLogRecordAttributes(_ string, inputData plog.Logs, consume func(idx int, attrs pcommon.Map)) {
	for _, ll := range inputData.ResourceLogs().All() {
		for _, sl := range ll.ScopeLogs().All() {
			for i, lr := range sl.LogRecords().All() {
				consume(i, lr.Attributes())
			}
		}
	}
}

func (r routingConnectorExecutor) ExecuteLogs(config, input string) (*Result, error) {
	return executeRoutingConnectorOperation(
		&r,
		config,
		input,
		r.logsUnmarshaler.UnmarshalLogs,
		r.logsMarshaler.MarshalLogs,
		r.consumeLogRecordAttributes,
		func(consumerFunc func(ctx context.Context, ld plog.Logs) error, option ...consumer.Option) (consumer.Logs, error) {
			return consumer.NewLogs(consumerFunc, option...)
		},
		func(pipelinesConsumers map[pipeline.ID]consumer.Logs) consumer.Logs {
			return connector.NewLogsRouter(pipelinesConsumers)
		},
		func(ctx context.Context, set connector.Settings, cfg component.Config, next consumer.Logs) (consumer.Logs, error) {
			return r.factory.CreateLogsToLogs(ctx, set, cfg, next)
		},
		func(input plog.Logs) plog.Logs {
			cp := plog.NewLogs()
			input.CopyTo(cp)
			return cp
		},
		func(consumer consumer.Logs, dataHandle plog.Logs) error {
			return consumer.ConsumeLogs(context.Background(), dataHandle)
		},
		r.observedLogs,
	)
}

func (r routingConnectorExecutor) consumeTraceRecordAttributes(_ string, inputData ptrace.Traces, consume func(idx int, attrs pcommon.Map)) {
	for _, rs := range inputData.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for i, sp := range ss.Spans().All() {
				consume(i, sp.Attributes())
			}
		}
	}
}

func (r routingConnectorExecutor) ExecuteTraces(config, input string) (*Result, error) {
	return executeRoutingConnectorOperation(
		&r,
		config,
		input,
		r.tracesUnmarshaler.UnmarshalTraces,
		r.tracesMarshaler.MarshalTraces,
		r.consumeTraceRecordAttributes,
		func(consumerFunc func(ctx context.Context, ld ptrace.Traces) error, option ...consumer.Option) (consumer.Traces, error) {
			return consumer.NewTraces(consumerFunc, option...)
		},
		func(pipelinesConsumers map[pipeline.ID]consumer.Traces) consumer.Traces {
			return connector.NewTracesRouter(pipelinesConsumers)
		},
		func(ctx context.Context, set connector.Settings, cfg component.Config, next consumer.Traces) (consumer.Traces, error) {
			return r.factory.CreateTracesToTraces(ctx, set, cfg, next)
		},
		func(input ptrace.Traces) ptrace.Traces {
			cp := ptrace.NewTraces()
			input.CopyTo(cp)
			return cp
		},
		func(consumer consumer.Traces, dataHandle ptrace.Traces) error {
			return consumer.ConsumeTraces(context.Background(), dataHandle)
		},
		r.observedLogs,
	)
}

func (r routingConnectorExecutor) consumeMetricRecordAttributes(context string, inputData pmetric.Metrics, consume func(idx int, attrs pcommon.Map)) {
	dpIndex := 0
	for _, rm := range inputData.ResourceMetrics().All() {
		for _, sm := range rm.ScopeMetrics().All() {
			for i, md := range sm.Metrics().All() {
				if context == routingConnectorAnyContext || context == "metric" {
					consume(i, md.Metadata())
				}
				if context == routingConnectorAnyContext || context == "datapoint" {
					switch md.Type() {
					case pmetric.MetricTypeSum:
						for _, dp := range md.Sum().DataPoints().All() {
							consume(dpIndex, dp.Attributes())
							dpIndex++
						}
					case pmetric.MetricTypeGauge:
						for _, dp := range md.Gauge().DataPoints().All() {
							consume(dpIndex, dp.Attributes())
							dpIndex++
						}
					case pmetric.MetricTypeHistogram:
						for _, dp := range md.Histogram().DataPoints().All() {
							consume(dpIndex, dp.Attributes())
							dpIndex++
						}
					case pmetric.MetricTypeExponentialHistogram:
						for _, dp := range md.ExponentialHistogram().DataPoints().All() {
							consume(dpIndex, dp.Attributes())
							dpIndex++
						}
					case pmetric.MetricTypeSummary:
						for _, dp := range md.Summary().DataPoints().All() {
							consume(dpIndex, dp.Attributes())
							dpIndex++
						}
					default:
						// No attributes to consume for this metric type
					}
				}
			}
		}
	}
}

func (r routingConnectorExecutor) ExecuteMetrics(config, input string) (*Result, error) {
	return executeRoutingConnectorOperation(
		&r,
		config,
		input,
		r.metricsUnmarshaler.UnmarshalMetrics,
		r.metricsMarshaler.MarshalMetrics,
		r.consumeMetricRecordAttributes,
		func(consumerFunc func(ctx context.Context, ld pmetric.Metrics) error, option ...consumer.Option) (consumer.Metrics, error) {
			return consumer.NewMetrics(consumerFunc, option...)
		},
		func(pipelinesConsumers map[pipeline.ID]consumer.Metrics) consumer.Metrics {
			return connector.NewMetricsRouter(pipelinesConsumers)
		},
		func(ctx context.Context, set connector.Settings, cfg component.Config, next consumer.Metrics) (consumer.Metrics, error) {
			return r.factory.CreateMetricsToMetrics(ctx, set, cfg, next)
		},
		func(input pmetric.Metrics) pmetric.Metrics {
			dh := pmetric.NewMetrics()
			input.CopyTo(dh)
			return dh
		},
		func(consumer consumer.Metrics, dataHandle pmetric.Metrics) error {
			return consumer.ConsumeMetrics(context.Background(), dataHandle)
		},
		r.observedLogs,
	)
}

func (r routingConnectorExecutor) ObservedLogs() *ObservedLogs {
	return r.observedLogs
}

func (r routingConnectorExecutor) Metadata() *Metadata {
	return r.metadata
}
