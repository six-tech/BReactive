export interface Library {
  id: 'btaffy' | 'bintl' | 'bi18n' | 'breactive';
  /** Display name, also the brand in the project switcher. */
  name: string;
  /** GitHub repository name; also the GitHub Pages path. */
  repoName: string;
  /** One line shown in the project switcher. */
  summary: string;
  repo: string;
  /** Published GitHub Pages site. */
  site: string;
  /** API docs URL, if the package publishes hosted API docs. */
  apiDocs?: string;
  pkg: string;
  /** Branch the Pages workflow deploys from. */
  branch: string;
}

const OWNER = 'six-tech';

const make = (lib: Omit<Library, 'repo' | 'site'>): Library => ({
  ...lib,
  repo: `https://github.com/${OWNER}/${lib.repoName}`,
  site: `https://${OWNER.toLowerCase()}.github.io/${lib.repoName}/`,
});

export const libraries: Library[] = [
  make({
    id: 'breactive',
    name: 'BReactive',
    repoName: 'BReactive',
    summary: 'Reactive state and DynamicData-style incremental collections in pure Blood',
    pkg: 'breactive',
    branch: 'main',
  }),
  make({
    id: 'btaffy',
    name: 'BTaffy',
    repoName: 'BTaffy',
    summary: 'CSS layout in pure Blood: Flexbox, Grid, Grid Lanes, Block, Float and out-of-flow',
    pkg: 'btaffy',
    branch: 'main',
  }),
  make({
    id: 'bintl',
    name: 'BIntl',
    repoName: 'BIntl',
    summary: 'Locale-aware plurals, numbers, dates, lists and collation for Blood',
    pkg: 'bintl',
    branch: 'main',
  }),
  make({
    id: 'bi18n',
    name: 'Bi18n',
    repoName: 'Bi18n',
    summary: 'Translations for Blood: Unicode MessageFormat 2 messages, bundles and a translator',
    pkg: 'bi18n',
    branch: 'main',
  }),
];

export const GITHUB_ORG = `https://github.com/${OWNER}`;

export const libraryById = (id: string): Library => {
  const lib = libraries.find((l) => l.id === id);
  if (!lib) throw new Error(`Unknown library: ${id}`);
  return lib;
};
