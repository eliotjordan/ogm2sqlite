# frozen_string_literal: true

require "openssl"
require "parquet"
require "json"
require "rsolr"
require "find"
require "debug"
require "faraday/net_http_persistent"
require "geo_combine/harvester"
require "geo_combine/indexer"
require "geo_combine/geo_blacklight_harvester"
load "lib/geometry.rb"

FIELD_MAP = {
  "dct_title_s" => "title",
  "dct_creator_sm" => "creator",
  "dct_publisher_sm" => "publisher",
  "dct_description_sm" =>  "description",
  "schema_provider_s" => "provider",
  "dct_accessRights_s" => "access_rights",
  "gbl_resourceClass_sm" => "resource_class",
  "gbl_resourceType_sm" => "resource_type",
  "dcat_theme_sm" => "theme",
  "dct_subject_sm" => "subject",
  "dct_spatial_sm" => "location",
  "dct_format_s" => "format",
  "dct_identifier_sm" => "identifier",
  "dct_references_s" => "references",
  "dct_temporal_sm" => "temporal",
  "gbl_wxsIdentifier_s" => "wxs_identifier",
  "gbl_mdModified_dt" => "modified",
  "locn_geometry" => "geometry",
  "dcat_bbox" => "bbox",
  "gbl_indexYear_im" => "index_year"
}

PARQUET_SCHEMA = Parquet::Schema.define do
  field :id, :string
  field :title, :string
  field :creator, :list, item: :string
  field :location, :list, item: :string
  field :publisher, :list, item: :string
  field :provider, :string
  field :access_rights, :string
  field :resource_class, :list, item: :string
  field :resource_type, :list, item: :string
  field :subject, :list, item: :string
  field :theme, :list, item: :string
  field :thumbnail, :string
  field :geojson, :string
end

Document = Struct.new(
  :id,
  :access_rights,
  :creator,
  :description,
  :format,
  :identifier,
  :location,
  :provider,
  :publisher,
  :resource_class,
  :resource_type,
  :subject,
  :temporal,
  :theme,
  :title
)

class Ogm2sqlite
  attr_reader :ogm_path, :logger, :output_path, :rows

  def initialize(ogm_path: "./tmp/opengeometadata/", output_path: "./tmp/ogm.parquet", logger: Logger.new($stdout))
    @ogm_path = ogm_path
    @logger = logger
    @output_path = output_path
    @rows = []
  end

  def convert
    docs_to_ingest.each do |doc|
      begin
        logger.info(doc["id"])
        remapped_doc = remap_and_clean(doc)
        rows << build_row(remapped_doc)
      rescue => e
        logger.warn("Error processing: #{doc["id"]}: #{e.message}")
        next
      end
    end

    Parquet.write_rows(rows,
                       schema: PARQUET_SCHEMA,
                       write_to: output_path,
                       compression: "snappy")
  end

  def convert_columnar
    docs_to_ingest.each do |doc|
      begin
        logger.info(doc["id"])
        remapped_doc = remap_and_clean(doc)
        rows << build_row(remapped_doc)
      rescue => e
        logger.warn("Error processing: #{doc["id"]}: #{e.message}")
        next
      end
    end

    batches = [rows.transpose]

    Parquet.write_columns(batches.each,
      schema: PARQUET_SCHEMA,
      write_to: output_path,
      compression: "zstd"  # Options: none, snappy, gzip, lz4, zstd
    )
  end

  private

  def build_row(doc)
    [
      doc["id"],
      doc["title"],
      Array(doc["creator"]),
      Array(doc["location"]),
      Array(doc["publisher"]),
      doc["provider"],
      doc["access_rights"],
      Array(doc["resource_class"]),
      Array(doc["resource_type"]),
      Array(doc["subject"]),
      Array(doc["theme"]),
      thumbnail_url(doc),
      geojson(doc)
    ]
  end

  def remap_and_clean(doc)
    remapped = remap_doc_keys(doc)
    clean_values(remapped)
  end

  def remap_doc_keys(doc)
    doc.to_a.map do |k, v|
      new_key = FIELD_MAP[k]
      if new_key
        [ new_key, v ]
      else
        [ k, v ]
      end
    end.to_h
  end

  # Strip invalid characters from json
  def clean_values(doc)
    doc.to_a.map do |k, v|
      new_val = if v.is_a? Array
        clean_array(v)
      elsif v.is_a? String
        v.gsub("'", "")
      else
        v
      end
      [ k, new_val ]
    end.to_h
  end

  def clean_array(value)
    value.map do |m|
      if m.is_a? String
        m.gsub("'", "")
      else
        m
      end
    end
  end

  def harvester
    @harvester ||= GeoCombine::Harvester.new(ogm_path: ogm_path)
  end

  def docs_to_ingest
    @docs_to_ingest ||= harvester.docs_to_index
  end

  def geojson(doc)
    return nil unless doc["bbox"]
    Geometry.new(doc["bbox"]).geojson
  end

  def thumbnail_url(doc)
    refs = doc["references"] || ""
    return if refs.empty?
    hsh = JSON.parse(refs)
    if hsh["http://schema.org/thumbnailUrl"] 
      return hsh["http://schema.org/thumbnailUrl"]
    elsif hsh["http://iiif.io/api/image"]
      return hsh["http://iiif.io/api/image"].gsub("info.json", "square/150,150/0/default.jpg")
    end
  end
end

Ogm2sqlite.new.convert_columnar
