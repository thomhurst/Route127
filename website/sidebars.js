/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docsSidebar: [
    {
      type: 'category',
      label: 'Get started',
      collapsed: false,
      items: ['intro', 'switching', 'connecting', 'in-process', 'troubleshooting'],
    },
    {
      type: 'category',
      label: 'Reference',
      collapsed: false,
      items: ['configuration', 'compatibility', 'metrics'],
    },
    {
      type: 'category',
      label: 'Integrations',
      collapsed: false,
      items: ['testcontainers', 'aspire'],
    },
    {
      type: 'category',
      label: 'Contributing',
      collapsed: false,
      items: ['run-from-source', 'architecture', 'performance', 'releasing'],
    },
  ],
};

export default sidebars;
