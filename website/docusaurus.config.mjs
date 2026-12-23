// @ts-check
import {route127Dark, route127Light} from './src/prism-themes.mjs';

const repository = 'https://github.com/thomhurst/Route127';

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'Route127',
  tagline: 'Lightweight, in-memory service bus emulators',
  favicon: 'img/favicon.svg',
  url: 'https://route127.tomlonghurst.dev',
  baseUrl: '/',
  organizationName: 'thomhurst',
  projectName: 'Route127',
  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',
  markdown: {
    // Files in docs/ are also read on GitHub, so .md is plain Markdown and only .mdx is MDX.
    format: 'detect',
    hooks: {onBrokenMarkdownLinks: 'throw', onBrokenMarkdownImages: 'throw'},
  },
  i18n: {defaultLocale: 'en', locales: ['en']},
  // docs/images holds artwork that the README also uses.
  staticDirectories: ['static', '../docs/images'],
  stylesheets: [
    {rel: 'preconnect', href: 'https://fonts.googleapis.com'},
    {rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: 'anonymous'},
    {
      rel: 'stylesheet',
      href: 'https://fonts.googleapis.com/css2?family=Overpass:ital,wght@0,400..900;1,400..900&family=Overpass+Mono:wght@400..700&display=swap',
    },
  ],
  plugins: [
    [
      '@signalwire/docusaurus-plugin-llms-txt',
      {
        siteDescription:
          'Route127 is a family of lightweight, in-memory service bus emulators for development and testing. The first emulates Azure Service Bus. It runs as a Docker image, inside a .NET process, from Testcontainers, or in an Aspire AppHost.',
        depth: 2,
        content: {
          enableLlmsFullTxt: true,
          relativePaths: false,
          excludeRoutes: ['/search'],
        },
      },
    ],
  ],
  themes: [
    [
      '@easyops-cn/docusaurus-search-local',
      /** @type {import('@easyops-cn/docusaurus-search-local').PluginOptions} */
      ({
        hashed: true,
        indexBlog: false,
        docsDir: '../docs',
        highlightSearchTermsOnTargetPage: true,
        explicitSearchResultPath: true,
      }),
    ],
  ],
  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          path: '../docs',
          sidebarPath: './sidebars.js',
          editUrl: ({docPath}) => `${repository}/edit/main/docs/${docPath}`,
          showLastUpdateTime: true,
        },
        blog: false,
        theme: {customCss: './src/css/custom.css'},
        sitemap: {changefreq: 'weekly', priority: 0.5},
      }),
    ],
  ],
  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      metadata: [
        {name: 'keywords', content: 'Azure Service Bus, emulator, AMQP, testing, Docker, .NET, Testcontainers, Aspire'},
      ],
      colorMode: {defaultMode: 'light', respectPrefersColorScheme: true},
      navbar: {
        title: 'Route127',
        logo: {alt: '', src: 'img/favicon.svg'},
        items: [
          {type: 'docSidebar', sidebarId: 'docsSidebar', position: 'left', label: 'Docs'},
          {to: '/docs/switching', label: 'Switch', position: 'left'},
          {to: '/docs/compatibility', label: 'Compatibility', position: 'left'},
          {href: 'https://tomlonghurst.dev/', label: 'More libraries', position: 'right'},
          {href: repository, label: 'GitHub', position: 'right'},
          {href: 'https://github.com/sponsors/thomhurst', label: 'Sponsor', position: 'right'},
        ],
      },
      footer: {
        style: 'dark',
        links: [
          {
            title: 'Learn',
            items: [
              {label: 'What is Route127?', to: '/docs'},
              {label: "Switch from Microsoft's emulator", to: '/docs/switching'},
              {label: 'Compatibility', to: '/docs/compatibility'},
              {label: 'Architecture', to: '/docs/architecture'},
            ],
          },
          {
            title: 'Project',
            items: [
              {label: 'GitHub', href: repository},
              {label: 'Progress', href: `${repository}/issues/1`},
              {label: 'MIT licence', href: `${repository}/blob/main/LICENSE`},
              {label: 'Sponsor', href: 'https://github.com/sponsors/thomhurst'},
            ],
          },
          {
            title: 'More libraries',
            items: [
              {label: 'TUnit', href: 'https://tunit.dev/'},
              {label: 'ModularPipelines', href: 'https://modularpipelines.tomlonghurst.dev/'},
              {label: 'Respire', href: 'https://respire.tomlonghurst.dev/'},
              {label: 'Kevlar', href: 'https://kevlar.tomlonghurst.dev/'},
              {label: 'Dekaf', href: 'https://dekaf.tomlonghurst.dev/'},
              {label: 'All projects', href: 'https://tomlonghurst.dev/'},
            ],
          },
        ],
        copyright: `Route127 is an independent project. It is not affiliated with or endorsed by Microsoft. © ${new Date().getFullYear()} Tom Longhurst.`,
      },
      prism: {
        theme: route127Light,
        darkTheme: route127Dark,
        additionalLanguages: ['csharp', 'java', 'bash', 'json', 'diff'],
      },
    }),
};

export default config;
