---
inclusion: fileMatch
fileMatchPattern: ["web/**/*.ts", "web/**/*.css", "web/**/*.html"]
---

# A SPA da curva

**Simples de propósito.** Já houve uma versão com SVG escrito à mão — foi
descartada por ser difícil de explicar em sala.

- Marcação **estática** no `index.html`; o `main.ts` só troca textos por id.
- Gráfico em Chart.js com configuração mínima.
- Cores só no `style.css`, em custom properties; o `chart.ts` as lê de lá.
  **Fundo branco, um tema só — não há modo escuro.**
- A tela é **read-only e só fala do papel**: último preço, máxima, mínima,
  pontos na curva e o gráfico. Offset, lag, duplicata e estado do grupo **não
  vão para a tela**.
