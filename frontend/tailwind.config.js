/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        ink: '#172033',
        slate: '#526173',
        cloud: '#f6f8fb',
        navy: '#17324d',
        coral: '#ef775f',
        mint: '#48a88f',
        line: '#e5eaf0',
      },
      boxShadow: {
        soft: '0 12px 36px rgba(31, 50, 71, 0.08)',
      },
    },
  },
  plugins: [],
}
