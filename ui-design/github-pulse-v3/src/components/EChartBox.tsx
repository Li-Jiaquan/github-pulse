import { useEffect, useRef } from 'react';
import { echarts, type ECharts, type EChartsCoreOption } from '../lib/echarts';

interface EChartBoxProps {
  option: EChartsCoreOption;
  className?: string;
  style?: React.CSSProperties;
  notMerge?: boolean;
  onChartReady?: (chart: ECharts) => void;
  onClick?: (params: Record<string, unknown>) => void;
  onMouseOver?: (params: Record<string, unknown>) => void;
  onMouseOut?: (params: Record<string, unknown>) => void;
  onUpdateAxisPointer?: (event: Record<string, unknown>) => void;
}

export function EChartBox({
  option,
  className = '',
  style,
  notMerge = false,
  onChartReady,
  onClick,
  onMouseOver,
  onMouseOut,
  onUpdateAxisPointer,
}: EChartBoxProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<ECharts | null>(null);

  const handlersRef = useRef({
    onChartReady,
    onClick,
    onMouseOver,
    onMouseOut,
    onUpdateAxisPointer,
  });
  handlersRef.current = {
    onChartReady,
    onClick,
    onMouseOver,
    onMouseOut,
    onUpdateAxisPointer,
  };

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const chart = echarts.init(el, undefined, { renderer: 'canvas' });
    chartRef.current = chart;
    handlersRef.current.onChartReady?.(chart);

    const handleClick = (params: unknown) => {
      handlersRef.current.onClick?.((params as Record<string, unknown>) || {});
    };
    const handleMouseOver = (params: unknown) => {
      handlersRef.current.onMouseOver?.((params as Record<string, unknown>) || {});
    };
    const handleMouseOut = (params: unknown) => {
      handlersRef.current.onMouseOut?.((params as Record<string, unknown>) || {});
    };
    const handleAxisPointer = (event: unknown) => {
      handlersRef.current.onUpdateAxisPointer?.((event as Record<string, unknown>) || {});
    };

    chart.on('click', handleClick);
    chart.on('mouseover', handleMouseOver);
    chart.on('mouseout', handleMouseOut);
    chart.on('updateAxisPointer', handleAxisPointer);

    let rafId = 0;
    const ro = new ResizeObserver(() => {
      if (rafId) window.cancelAnimationFrame(rafId);
      rafId = window.requestAnimationFrame(() => {
        if (!chart.isDisposed()) {
          chart.resize();
        }
      });
    });
    ro.observe(el);

    return () => {
      if (rafId) window.cancelAnimationFrame(rafId);
      ro.disconnect();
      chart.off('click', handleClick);
      chart.off('mouseover', handleMouseOver);
      chart.off('mouseout', handleMouseOut);
      chart.off('updateAxisPointer', handleAxisPointer);
      chart.dispose();
      chartRef.current = null;
    };
  }, []);

  useEffect(() => {
    const chart = chartRef.current;
    if (!chart || chart.isDisposed()) return;

    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    chart.setOption(
      reduced ? { ...option, animation: false } : option,
      { notMerge, lazyUpdate: true }
    );
  }, [option, notMerge]);

  return <div ref={containerRef} className={className} style={style} />;
}
