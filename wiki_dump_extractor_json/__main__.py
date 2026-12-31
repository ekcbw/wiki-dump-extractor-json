import argparse, json, sys
from .extractor import benchmark, extract_wiki_dump, lookup_from_extracted, \
                       search_in_extracted
from . import find_section_from_path, get_entire_text_from_section, \
              get_toc_from_sections, get_toc_lines

def main(prog_name='python -m wiki_dump_extractor_json'):
    parser = argparse.ArgumentParser(prog=prog_name, add_help=False)
    parser.add_argument("path", type=str, nargs='?',
        help="wiki XML dump path, or extracted output path "
             "when --lookup/--search is used")
    parser.add_argument("-h", "--help", action="store_true",
        help="show this help message and exit")
    parser.add_argument("-o", "--output", type=str, default=None,
        help="output path of the extraction")
    parser.add_argument("--lookup", type=str, default=None, metavar="TITLE",
        help="look up an extracted page by its title")
    parser.add_argument("--search", type=str, default=None, metavar="TITLE",
        help="search extracted page titles matching the given keyword")
    parser.add_argument("--toc", action="store_true",
        help="with --lookup: list the table of contents "
             "(all sections and subsections)")
    parser.add_argument("--section", type=str, default=None, metavar="SECTION",
        help="with --lookup: get a section by name, or a nested path "
             "like 'Top section > Sub section'")
    parser.add_argument("--limit", type=int, default=50,
        help="with --search: maximum number of titles to list "
             "(default 50, 0 for no limit)")
    parser.add_argument("--workers", type=int, default=None)
    parser.add_argument("--benchmark", action="store_true")

    args = parser.parse_args()
    if args.help or not args.path:
        parser.print_help()
        print(f"""\nexamples:
  {prog_name} -o output_path pages.xml
  {prog_name} --benchmark pages.xml
  {prog_name} --lookup <title> output_path
  {prog_name} --lookup <title> --toc output_path
  {prog_name} --lookup <title> --section "Top section > Sub section" output_path
  {prog_name} --search <title> output_path
""", end="")
        if not args.help:
            print("\nThe following arguments are required: path")
        return

    if args.lookup is not None and args.search is not None:
        parser.error("--lookup and --search cannot be used together")
    if (args.toc or args.section is not None) and args.lookup is None:
        parser.error("--toc and --section can only be used with --lookup")

    if args.benchmark:
        benchmark(args.path)
    elif args.search is not None:
        titles = search_in_extracted(args.path, args.search,
                                     args.limit or None)
        if titles:
            print("\n".join(titles))
        else:
            print(f"No titles matching {args.search!r} found",
                  file=sys.stderr)
    elif args.lookup is not None:
        page = lookup_from_extracted(args.path, args.lookup)
        if args.section is not None:
            try:
                node = find_section_from_path(page, args.section)
            except ValueError as err:
                print(f"{err}. Use --toc to list the table of contents "
                      f"of {args.lookup!r}", file=sys.stderr)
                raise SystemExit(1) from None
            toc = get_toc_from_sections(node)["sub"]
        else:
            node, toc = page, page["toc"]

        if args.toc:
            toc_lines = list(get_toc_lines(toc))
            if toc_lines:
                print("\n".join(toc_lines))
            else:
                print("no (sub)sections found", file=sys.stderr)
        elif args.section is not None:
            print(get_entire_text_from_section(node))
        else:
            print(json.dumps(page, ensure_ascii=False, indent=2))
    else:
        if args.output is None:
            parser.error("either -o option, --lookup or --search is required")

        extract_wiki_dump(args.path, args.output, args.workers)

def main_cli():
    main(prog_name="wiki-dump-extractor-json")

if __name__ == "__main__":main()
