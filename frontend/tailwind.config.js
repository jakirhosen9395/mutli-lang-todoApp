/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{js,jsx}'],
  theme: {
    extend: {
      colors: {
        brand: {
          50: '#eef9ff',
          100: '#d7f0ff',
          200: '#aee3ff',
          300: '#75ceff',
          400: '#3ab0ff',
          500: '#1f94ff',
          600: '#0f73db',
          700: '#0b58b0',
          800: '#0b4a8f',
          900: '#0c3f76'
        }
      }
    }
  },
  plugins: []
};
