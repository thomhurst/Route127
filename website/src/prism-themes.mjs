// Code colours come from the palette in css/custom.css.

function theme({background, plain, comment, keyword, string, number, type, method, punctuation}) {
  return {
    plain: {color: plain, backgroundColor: background},
    styles: [
      {types: ['comment', 'prolog', 'doctype', 'cdata'], style: {color: comment, fontStyle: 'italic'}},
      {types: ['keyword', 'builtin', 'important', 'atrule', 'operator-keyword'], style: {color: keyword}},
      {types: ['string', 'char', 'attr-value', 'regex', 'url', 'interpolation-string'], style: {color: string}},
      {types: ['number', 'boolean', 'constant', 'symbol'], style: {color: number}},
      {types: ['class-name', 'namespace', 'type-expression', 'return-type', 'generic'], style: {color: type}},
      {types: ['function', 'method', 'attr-name', 'property'], style: {color: method}},
      {types: ['punctuation', 'operator'], style: {color: punctuation}},
      {types: ['variable', 'parameter'], style: {color: plain}},
      {types: ['deleted'], style: {color: '#b8261f'}},
      {types: ['inserted'], style: {color: '#2f7252'}},
    ],
  };
}

export const route127Light = theme({
  background: '#ffffff',
  plain: '#17212b',
  comment: '#66727d',
  keyword: '#b8261f',
  string: '#2f7252',
  number: '#8a5a00',
  type: '#1f6480',
  method: '#17324d',
  punctuation: '#5b6873',
});

export const route127Dark = theme({
  background: '#182430',
  plain: '#e6edf1',
  comment: '#8b9aa7',
  keyword: '#ff9a92',
  string: '#93cdb0',
  number: '#ffc53d',
  type: '#a3d2e2',
  method: '#ffe39a',
  punctuation: '#a3b0bb',
});
