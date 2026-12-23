/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docsSidebar: [
    {
      type: 'category',
      label: 'Get started',
      collapsed: false,
      items: ['intro', 'run-from-source', 'connecting', 'in-process', 'troubleshooting'],
    },
    {
      type: 'category',
      label: 'Reference',
      collapsed: false,
      items: ['configuration', 'compatibility', 'metrics'],
    },
    {
      type: 'category',
      label: 'Contributing',
      collapsed: false,
      items: ['architecture', 'performance', 'releasing'],
    },
  ],
};

export default sidebars;
