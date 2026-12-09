import type { Issue } from './model.js';

const messages: Record<string, string> = {
  field_count: 'Ожидаются ровно два поля: баркод и остаток.',
  invalid_barcode: 'Баркод пуст или окружён пробелами; позиция исключена.',
  quantity_empty: 'Количество не указано.',
  quantity_negative: 'Количество отрицательное; требуется неотрицательное целое.',
  quantity_fractional: 'Указана дробь; округление не выполняется.',
  quantity_non_numeric: 'Количество содержит текст или неподдерживаемый формат числа.',
  quantity_out_of_range: 'Количество превышает допустимый точный целочисленный диапазон.',
  duplicate_conflict: 'Строки одного баркода противоречат друг другу; вся позиция исключена.',
  barcode_quarantined: 'Другая строка этого баркода повреждена; вся позиция исключена.',
  barcode_not_in_catalog: 'Баркод не найден в каталоге WB.',
  ambiguous_barcode: 'Баркод соответствует нескольким размерам WB; позиция исключена.',
  size_has_quarantined_alias: 'Другой баркод этого размера содержит ошибку; размер исключён.',
  size_alias_conflict: 'Баркоды одного размера содержат разные остатки; размер исключён.',
  csv_unreadable_or_malformed: 'Файл содержит неверную кодировку UTF-8 или нарушенную структуру CSV.',
  invalid_csv_header: 'Ожидается заголовок «баркод;остаток».',
  source_empty: 'В файле нет записей данных; прежняя версия сохранена.',
  source_no_candidates: 'В файле нет пригодных позиций; прежняя версия сохранена.',
  source_integrity_mismatch: 'Размер, число записей или хеш не совпали с манифестом; файл не опубликован.',
  source_changed_during_read: 'Файл изменился во время чтения; требуется повторный проход.',
  source_not_ready: 'Нет стабильного манифеста готовности; рабочая версия не опубликована.',
  source_manifest_invalid: 'Манифест готовности не соответствует договору источника.',
  source_kind_unsupported: 'Поддерживаются только полные снимки; поставка изменений отклонена.',
  source_version_regression: 'Версия старше уже опубликованной; откат отклонён.',
  source_version_conflict: 'Номер опубликованной версии повторно использован с другими метаданными.',
  source_missing: 'Рабочая выгрузка недоступна; прежняя версия сохранена.',
  interrupted: 'Операция прервана; незавершённая версия не опубликована.',
  internal_error: 'Внутренняя ошибка операции; результат требует проверки.',
};
export function issueMessage(code: string): string { return messages[code] ?? code; }
export function issue(code: string, details: Omit<Issue, 'code' | 'message'> = {}): Issue {
  return { code, message: issueMessage(code), ...details };
}
