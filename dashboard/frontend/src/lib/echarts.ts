import * as echarts from 'echarts/core';
import { LineChart } from 'echarts/charts';
import {
  GridComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';

echarts.use([
  LineChart,
  GridComponent,
  TooltipComponent,
  CanvasRenderer,
]);

export { echarts };
export type { ECharts, EChartsCoreOption } from 'echarts/core';

export const SWISS_TOOLTIP_BASE = {
  backgroundColor: '#f8f8f5',
  borderColor: '#b9bdb5',
  borderWidth: 1,
  padding: [8, 10],
  textStyle: {
    color: '#181b19',
    fontFamily: 'Geist, "Microsoft YaHei", sans-serif',
    fontSize: 11,
  },
  extraCssText: 'box-shadow: none; border-radius: 3px;',
};
