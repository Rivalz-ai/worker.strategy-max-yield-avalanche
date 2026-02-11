package euler

const ABI = `[
  {"constant":true,"inputs":[],"name":"asset","outputs":[{"name":"","type":"address"}],"type":"function"},
  {"constant":true,"inputs":[{"name":"owner","type":"address"}],"name":"balanceOf","outputs":[{"name":"","type":"uint256"}],"type":"function"},
  {"constant":true,"inputs":[{"name":"shares","type":"uint256"}],"name":"convertToAssets","outputs":[{"name":"","type":"uint256"}],"type":"function"},
  {"constant":false,"inputs":[{"name":"assets","type":"uint256"},{"name":"receiver","type":"address"}],
   "name":"deposit","outputs":[{"name":"shares","type":"uint256"}],"type":"function"},
  {"constant":false,"inputs":[{"name":"shares","type":"uint256"},{"name":"receiver","type":"address"},{"name":"owner","type":"address"}],
   "name":"redeem","outputs":[{"name":"assets","type":"uint256"}],"type":"function"},
  {"constant":false,"inputs":[{"name":"assets","type":"uint256"},{"name":"receiver","type":"address"},{"name":"owner","type":"address"}],
   "name":"withdraw","outputs":[{"name":"shares","type":"uint256"}],"type":"function"}
]`
