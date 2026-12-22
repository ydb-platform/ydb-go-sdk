{% for section in sections.values() -%}
{% for category in definitions if category in section -%}
{% set entries = section[category] | select | list -%}
{% if entries -%}
{{ "\n" -}}
### {{ definitions[category].name }}

{% for text in entries -%}
* {{ text }}
{% endfor -%}
{% endif -%}
{% endfor -%}
{% endfor -%}
{{ "\n" -}}
