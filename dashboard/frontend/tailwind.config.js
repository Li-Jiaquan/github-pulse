/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        primary: '#000000',
        'on-primary': '#ffffff',
        secondary: '#006e2d',
        'on-secondary': '#ffffff',
        'secondary-container': '#7cf994',
        'on-secondary-container': '#007230',
        'on-tertiary-container': '#e45405',
        'accent-text': '#a33600',
        'tertiary-fixed': '#ffdbce',
        background: '#f9f9fa',
        surface: '#f9f9fa',
        'surface-container-lowest': '#ffffff',
        'surface-container-low': '#f3f3f4',
        'surface-container': '#eeeeef',
        'surface-container-high': '#e8e8e9',
        'on-surface': '#1a1c1d',
        'on-surface-variant': '#47464b',
        outline: '#77767b',
        'outline-variant': '#c8c5cb',
      },
      borderRadius: {
        DEFAULT: '0.25rem',
        lg: '0.5rem',
        xl: '0.75rem',
        full: '9999px',
      },
      fontFamily: {
        headline: ['Geist', 'PingFang SC', 'Microsoft YaHei', 'sans-serif'],
        display: ['Geist', 'PingFang SC', 'Microsoft YaHei', 'sans-serif'],
        body: ['Inter', 'PingFang SC', 'Microsoft YaHei', 'sans-serif'],
        label: ['JetBrains Mono', 'monospace'],
      },
    },
  },
  plugins: [],
};
