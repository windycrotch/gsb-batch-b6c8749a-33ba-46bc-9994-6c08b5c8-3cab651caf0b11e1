// Copyright 2026 The Casdoor Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package casdoorsdk

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"strings"
)

// xlsxRow is one row of an Excel sheet: Number is the 1-based row number as it
// appears in Excel, Cells holds the cell values by column (index 0 is column A).
type xlsxRow struct {
	Number int
	Cells  []string
}

// readXlsx reads the first sheet of an Excel (.xlsx) file. It supports the cell
// encodings produced by Excel and by buildXlsx: shared strings, inline strings
// and plain values. It deliberately implements only the small subset of the
// format that the user import needs, so that the SDK does not take a dependency
// on a full spreadsheet library.
func readXlsx(fileBytes []byte) ([]xlsxRow, error) {
	zr, err := zip.NewReader(bytes.NewReader(fileBytes), int64(len(fileBytes)))
	if err != nil {
		return nil, fmt.Errorf("the file is not a valid .xlsx file: %v", err)
	}

	var sharedStrings []string
	var sheetData []byte
	for _, f := range zr.File {
		switch f.Name {
		case "xl/sharedStrings.xml":
			data, err := readZipFile(f)
			if err != nil {
				return nil, err
			}
			sharedStrings, err = parseSharedStrings(data)
			if err != nil {
				return nil, fmt.Errorf("failed to parse the shared strings of the .xlsx file: %v", err)
			}
		case "xl/worksheets/sheet1.xml":
			if sheetData, err = readZipFile(f); err != nil {
				return nil, err
			}
		}
	}
	if sheetData == nil {
		return nil, fmt.Errorf("the .xlsx file has no first sheet (xl/worksheets/sheet1.xml)")
	}

	return parseSheet(sheetData, sharedStrings)
}

func readZipFile(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, fmt.Errorf("failed to open %s in the .xlsx file: %v", f.Name, err)
	}
	defer rc.Close()

	return io.ReadAll(rc)
}

type xlsxSharedStrings struct {
	Items []struct {
		Texts []string `xml:"t"`
	} `xml:"si"`
}

func parseSharedStrings(data []byte) ([]string, error) {
	var sst xlsxSharedStrings
	if err := xml.Unmarshal(data, &sst); err != nil {
		return nil, err
	}

	result := make([]string, len(sst.Items))
	for i, item := range sst.Items {
		// a shared string can be split into several <t> runs
		result[i] = strings.Join(item.Texts, "")
	}
	return result, nil
}

type xlsxSheet struct {
	Rows []struct {
		Number int `xml:"r,attr"`
		Cells  []struct {
			Ref    string `xml:"r,attr"`
			Type   string `xml:"t,attr"`
			Value  string `xml:"v"`
			Inline string `xml:"is>t"`
		} `xml:"c"`
	} `xml:"sheetData>row"`
}

func parseSheet(data []byte, sharedStrings []string) ([]xlsxRow, error) {
	var sheet xlsxSheet
	if err := xml.Unmarshal(data, &sheet); err != nil {
		return nil, fmt.Errorf("failed to parse the first sheet of the .xlsx file: %v", err)
	}

	rows := make([]xlsxRow, 0, len(sheet.Rows))
	for i, row := range sheet.Rows {
		number := row.Number
		if number == 0 {
			number = i + 1
		}

		var cells []string
		for j, cell := range row.Cells {
			column := j
			if cell.Ref != "" {
				column = xlsxColumnIndex(cell.Ref)
			}
			for len(cells) <= column {
				cells = append(cells, "")
			}

			switch cell.Type {
			case "s":
				index := 0
				if _, err := fmt.Sscanf(cell.Value, "%d", &index); err != nil || index < 0 || index >= len(sharedStrings) {
					return nil, fmt.Errorf("the cell %s references the shared string %q, which does not exist", cell.Ref, cell.Value)
				}
				cells[column] = sharedStrings[index]
			case "inlineStr":
				cells[column] = cell.Inline
			default:
				cells[column] = cell.Value
			}
		}
		rows = append(rows, xlsxRow{Number: number, Cells: cells})
	}

	return rows, nil
}

// xlsxColumnIndex returns the 0-based column index of a cell reference like "B12".
func xlsxColumnIndex(ref string) int {
	column := 0
	for _, c := range ref {
		if c < 'A' || c > 'Z' {
			break
		}
		column = column*26 + int(c-'A'+1)
	}
	return column - 1
}

// buildXlsx builds a minimal Excel (.xlsx) file whose first sheet has the given
// rows, using shared strings for every cell. It is the inverse of readXlsx.
func buildXlsx(rows [][]string) ([]byte, error) {
	var sharedStrings, sheetRows strings.Builder
	count := 0
	for i, row := range rows {
		fmt.Fprintf(&sheetRows, `<row r="%d">`, i+1)
		for j, cell := range row {
			fmt.Fprintf(&sheetRows, `<c r="%c%d" t="s"><v>%d</v></c>`, 'A'+j, i+1, count)
			fmt.Fprintf(&sharedStrings, `<si><t>%s</t></si>`, escapeXml(cell))
			count++
		}
		sheetRows.WriteString(`</row>`)
	}

	files := []struct{ name, content string }{
		{"[Content_Types].xml", `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
<Override PartName="/xl/sharedStrings.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>
</Types>`},
		{"_rels/.rels", `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>`},
		{"xl/workbook.xml", `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets>
</workbook>`},
		{"xl/_rels/workbook.xml.rels", `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="sharedStrings.xml"/>
</Relationships>`},
		{"xl/worksheets/sheet1.xml", `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>` + sheetRows.String() + `</sheetData></worksheet>`},
		{"xl/sharedStrings.xml", fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="%d" uniqueCount="%d">%s</sst>`, count, count, sharedStrings.String())},
	}

	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for _, file := range files {
		f, err := w.Create(file.name)
		if err != nil {
			return nil, fmt.Errorf("failed to create %s in the .xlsx file: %v", file.name, err)
		}
		if _, err = f.Write([]byte(file.content)); err != nil {
			return nil, fmt.Errorf("failed to write %s in the .xlsx file: %v", file.name, err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("failed to close the .xlsx file: %v", err)
	}

	return buf.Bytes(), nil
}

func escapeXml(s string) string {
	var b bytes.Buffer
	// xml.EscapeText never fails on a bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
