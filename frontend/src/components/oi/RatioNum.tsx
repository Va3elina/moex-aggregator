import { fmtRatio } from './screenerShared';

/** «4,3×» для колонки «Сила» с поджатым десятичным разделителем. В моноширинном
 *  шрифте запятая занимает целую клетку и раздвигала «4 , 3» — число выглядело
 *  шире и иначе, чем «79%» в соседней «Доле». Общий для таблицы на ПК и
 *  мобильной ленты скринера. */
export default function RatioNum({ r }: { r: number }) {
  const s = fmtRatio(r);
  const m = s.match(/^(\d+)([.,])(\d)(×)$/);
  if (!m) return <>{s}</>;
  return <>{m[1]}<span style={{ margin: '0 -0.22em' }}>{m[2]}</span>{m[3]}{m[4]}</>;
}
