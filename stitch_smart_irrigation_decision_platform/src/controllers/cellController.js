const store = require('../data/data_store');

exports.getCells = (req, res) => {
  const cells = store.cells;
  const etag = `"cells-v1.0-${cells.length}"`;
  
  if (req.headers['if-none-match'] === etag) {
    return res.status(304).end();
  }
  
  res.setHeader('ETag', etag);
  res.setHeader('Cache-Control', 'public, max-age=86400');
  res.json({
    status: 'SUCCESS',
    total_cells: cells.length,
    province_breakdown: {
      'An Giang': cells.filter(c => c.province === 'An Giang').length,
      'Đồng Tháp': cells.filter(c => c.province === 'Đồng Tháp').length
    },
    data: cells
  });
};

exports.getCellById = (req, res) => {
  const cell = store.cellsMap.get(req.params.id);
  if (!cell) {
    return res.status(404).json({ status: 'ERROR', message: `Cell ${req.params.id} not found` });
  }
  res.json({ status: 'SUCCESS', data: cell });
};