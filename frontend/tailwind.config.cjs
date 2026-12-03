module.exports = {
  content: ['./index.html', './src/**/*.{js,svelte}'],
  theme: {
    extend: {
      colors: {
        ink: '#172033',
        muted: '#68758a',
        canvas: '#f4f6fa',
        line: '#e4e8f0',
        brand: '#4f67d8'
      },
      boxShadow: {
        panel: '0 14px 44px rgba(25, 38, 70, 0.07)'
      }
    }
  },
  plugins: []
};
