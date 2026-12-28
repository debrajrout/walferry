// Which Markdown file becomes which page. The files stay where they are and also read well on GitHub.
export const pages = [
  { from: 'examples/quickstart/README.md', to: 'quickstart', title: 'Try it in five minutes', description: 'Start Postgres, Kafka and walferry with Docker, and watch a change arrive.' },
  { from: 'docs/GOALS.md', to: 'goals', title: 'What we want to achieve', description: 'Why walferry exists, its goals in order, and what is not done yet.' },
  { from: 'docs/HOW-IT-WORKS.md', to: 'how-it-works', title: 'How walferry works', description: 'One row on its way from Postgres to Kafka, and what happens when something dies on the way.' },
  { from: 'docs/CONFIG.md', to: 'configuration', title: 'Configuration', description: 'Every setting of walferry, its default and what it means.' },
  { from: 'docs/OPERATE.md', to: 'operate', title: 'Run and monitor it', description: 'Postgres setup, metrics and alerts, failover to a standby, and what to do when a pipeline stops.' },
  { from: 'docs/COMPARISON.md', to: 'debezium', title: 'Compared with Debezium', description: 'What Debezium loses or changes and walferry keeps, with a test for each statement.' },
  { from: 'lab/baseline/README.md', to: 'benchmarks', title: 'Benchmarks', description: 'Speed, memory and delay of walferry, Debezium and DeltaForge on the same load, and how to repeat it.' },
  { from: 'lab/check/README.md', to: 'correctness', title: 'How we check it', description: 'The test kit that kills walferry, Postgres and Kafka at random moments and compares every row.' },
  { from: 'ROADMAP.md', to: 'roadmap', title: 'Roadmap', description: 'What comes before a first release, and what comes later.' },
  { from: 'CHANGELOG.md', to: 'changelog', title: 'Changelog', description: 'What changed in walferry.' },
];
