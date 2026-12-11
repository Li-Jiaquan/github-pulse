import * as echarts from 'echarts/core';
import { BarChart, EffectScatterChart, LineChart, PieChart } from 'echarts/charts';
import {
  GraphicComponent,
  GridComponent,
  MarkLineComponent,
  MarkPointComponent,
  TooltipComponent,
} from 'echarts/components';
import { UniversalTransition } from 'echarts/features';
import { CanvasRenderer } from 'echarts/renderers';

echarts.use([
  LineChart,
  BarChart,
  PieChart,
  EffectScatterChart,
  GridComponent,
  TooltipComponent,
  MarkPointComponent,
  MarkLineComponent,
  GraphicComponent,
  UniversalTransition,
  CanvasRenderer,
]);

export { echarts };
export type { ECharts, EChartsCoreOption } from 'echarts/core';

export const SWISS_TOOLTIP_BASE = {
  backgroundColor: 'rgba(255, 255, 255, 0.96)',
  borderColor: '#c8c5cb',
  borderWidth: 1,
  padding: [8, 10],
  textStyle: {
    color: '#1a1c1d',
    fontFamily: 'JetBrains Mono, Inter, sans-serif',
    fontSize: 11,
  },
  extraCssText: 'box-shadow: 0 4px 14px rgba(24, 24, 27, 0.08); border-radius: 8px;',
};
